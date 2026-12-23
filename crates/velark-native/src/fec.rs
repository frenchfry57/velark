//! Erasure code for fragmented messages: a systematic Cauchy Reed-Solomon code
//! over GF(2^8). Any `k` distinct shards of a message rebuild its `k` data shards.
//!
//! This is not cryptography. Every shard was authenticated before it gets here.

use crate::wire::MAX_FRAGMENT;

/// Messages with more data shards than this are repaired by retransmission only.
pub(crate) const MAX_DATA: usize = 128;
pub(crate) const MAX_PARITY: usize = 64;

/// Multiplicative inverses modulo x^8 + x^4 + x^3 + x^2 + 1.
pub(crate) const INVERSE: [u8; 256] = {
    let mut table = [0; 256];
    let mut a = 1;
    while a < 256 {
        // a^254 = a^-1.
        let (mut power, mut result, mut e) = (a as u8, 1, 254);
        while e > 0 {
            if e & 1 == 1 {
                result = mul(result, power);
            }
            power = mul(power, power);
            e >>= 1;
        }
        table[a] = result;
        a += 1;
    }
    table
};
pub(crate) const fn mul(mut a: u8, mut b: u8) -> u8 {
    let mut r = 0;
    while b != 0 {
        if b & 1 == 1 {
            r ^= a;
        }
        a = (a << 1) ^ ((a >> 7) * 0x1d);
        b >>= 1;
    }
    r
}

/// Coefficient of data shard `col` in parity shard `row`. Columns of the Cauchy
/// matrix are scaled so that row 0 is a plain XOR.
fn coefficient(row: usize, col: usize) -> u8 {
    debug_assert!(row < MAX_PARITY && col < MAX_DATA);
    let (row, col) = (255 - row as u8, col as u8);
    mul(INVERSE[(row ^ col) as usize], 255 ^ col)
}

fn xor(out: &mut [u8], input: &[u8]) {
    for (o, i) in out.iter_mut().zip(input) {
        *o ^= i;
    }
}

/// A sum of scaled shards. Sorting terms by the bits of their factors leaves plain
/// XORs per shard and one round of doubling at the end.
struct Sum([[u8; MAX_FRAGMENT]; 8]);
impl Sum {
    fn new() -> Self {
        Self([[0; MAX_FRAGMENT]; 8])
    }
    fn add(&mut self, factor: u8, shard: &[u8]) {
        for (bit, part) in self.0.iter_mut().enumerate() {
            if factor >> bit & 1 == 1 {
                xor(part, shard);
            }
        }
    }
    fn finish(&self, out: &mut [u8]) {
        out.copy_from_slice(&self.0[7][..out.len()]);
        for part in self.0[..7].iter().rev() {
            for (o, p) in out.iter_mut().zip(part) {
                *o = (*o << 1) ^ ((*o >> 7) * 0x1d) ^ p;
            }
        }
    }
}

/// Write parity shard `row` of `data` into `out`. A short last shard counts as
/// padded with zeros.
pub(crate) fn encode(data: &[u8], row: usize, out: &mut [u8]) {
    if row == 0 {
        out.fill(0);
        data.chunks(out.len()).for_each(|shard| xor(out, shard));
        return;
    }
    let mut sum = Sum::new();
    for (col, shard) in data.chunks(out.len()).enumerate() {
        sum.add(coefficient(row, col), shard);
    }
    sum.finish(out);
}

/// Rebuild the `missing` shards of `data` from as many `(row, parity shard)` pairs.
/// Missing shards may hold anything beforehand. Returns false if the inputs do
/// not match up.
pub(crate) fn decode(
    data: &mut [u8],
    size: usize,
    missing: &[usize],
    parity: &[(usize, Vec<u8>)],
) -> bool {
    let n = missing.len();
    if n > MAX_PARITY || size > MAX_FRAGMENT || parity.len() != n {
        return false;
    }
    let Some(inverse) = invert(parity.iter().map(|p| p.0), missing) else {
        return false;
    };
    // Remove the known shards, leaving one equation in the missing ones per row.
    let mut left = vec![0; n * size];
    for ((row, shard), out) in parity.iter().zip(left.chunks_exact_mut(size)) {
        if shard.len() != size {
            return false;
        }
        let mut sum = Sum::new();
        sum.add(1, shard);
        for (col, known) in data.chunks_exact(size).enumerate() {
            if !missing.contains(&col) {
                sum.add(coefficient(*row, col), known);
            }
        }
        sum.finish(out);
    }
    for (col, factors) in missing.iter().zip(&inverse) {
        let mut sum = Sum::new();
        for (factor, shard) in factors.iter().zip(left.chunks_exact(size)) {
            sum.add(*factor, shard);
        }
        sum.finish(&mut data[col * size..][..size]);
    }
    true
}

/// Invert the matrix of coefficients by Gauss-Jordan elimination. Every square
/// submatrix of a Cauchy matrix has an inverse, unless a row appears twice.
fn invert(rows: impl Iterator<Item = usize>, columns: &[usize]) -> Option<Vec<Vec<u8>>> {
    let n = columns.len();
    let mut matrix: Vec<Vec<u8>> = rows
        .enumerate()
        .map(|(i, row)| {
            let mut line: Vec<u8> = columns.iter().map(|c| coefficient(row, *c)).collect();
            line.extend((0..n).map(|j| u8::from(i == j)));
            line
        })
        .collect();
    for i in 0..n {
        let pivot = (i..n).find(|&r| matrix[r][i] != 0)?;
        matrix.swap(i, pivot);
        let scale = INVERSE[matrix[i][i] as usize];
        matrix[i].iter_mut().for_each(|m| *m = mul(*m, scale));
        let line = matrix[i].clone();
        for (r, other) in matrix.iter_mut().enumerate() {
            let factor = other[i];
            if r != i && factor != 0 {
                for (m, l) in other.iter_mut().zip(&line) {
                    *m ^= mul(factor, *l);
                }
            }
        }
    }
    Some(matrix.into_iter().map(|line| line[n..].to_vec()).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn field_arithmetic_holds() {
        for a in 1..=255u8 {
            assert_eq!(mul(a, INVERSE[a as usize]), 1);
            for b in [0, 1, 2, 87, 255] {
                assert_eq!(mul(a, b), mul(b, a));
                assert_eq!(mul(a, b ^ 5), mul(a, b) ^ mul(a, 5));
                let mut out = [0; 19];
                let mut sum = Sum::new();
                sum.add(a, &[b; 19]);
                sum.add(1, &[7; 12]);
                sum.finish(&mut out);
                assert_eq!((out[11], out[12]), (7 ^ mul(a, b), mul(a, b)));
            }
        }
        assert!((0..MAX_DATA).all(|c| coefficient(0, c) == 1));
    }

    #[test]
    fn any_k_shards_rebuild_the_message() {
        let mut x = 1u64;
        let mut random = |n: usize| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x >> 20) as usize % n
        };
        for round in 0..400 {
            let size = 24;
            let k = 2 + random(if round % 20 == 0 { 126 } else { 20 });
            let short = random(size);
            let original: Vec<u8> = (0..k * size - short).map(|_| random(256) as u8).collect();
            let mut data = original.clone();
            data.resize(k * size, 0);
            let mut missing: Vec<usize> = (0..k).collect();
            while missing.len() > MAX_PARITY || (missing.len() > 1 && random(4) > 0) {
                missing.remove(random(missing.len()));
            }
            let mut rows: Vec<usize> = (0..MAX_PARITY).collect();
            while rows.len() > missing.len() {
                rows.swap_remove(random(rows.len()));
            }
            let parity: Vec<_> = rows
                .into_iter()
                .map(|row| {
                    let mut shard = vec![0; size];
                    encode(&original, row, &mut shard);
                    (row, shard)
                })
                .collect();
            for m in &missing {
                data[m * size..][..size].fill(0xee);
            }
            assert!(decode(&mut data, size, &missing, &parity));
            assert_eq!(data[..original.len()], original);
            assert!(data[original.len()..].iter().all(|b| *b == 0));
        }
    }

    #[test]
    fn mismatched_input_is_refused() {
        let mut data = [0; 40];
        assert!(!decode(&mut data, 10, &[0], &[]));
        assert!(!decode(&mut data, 10, &[0], &[(0, vec![0; 9])]));
        let twice = &[(3, vec![1; 10]), (3, vec![1; 10])];
        assert!(!decode(&mut data, 10, &[0, 1], twice));
    }
}
