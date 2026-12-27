# Check out one variant. The old one gets the benchmark too, without the mode it does not have.
set -e
git fetch -q origin
example=crates/velark-kit/examples/latency.rs
case $1 in
new) git checkout -qf --detach "$NEW" ;;
base)
  git checkout -qf --detach "$BASE"
  git show "$NEW:$example" > $example
  sed -i -e 's/Limits, Node, Polled, PublicKey/Limits, Node, PublicKey/' \
    -e 's/^const WAYS: .*/const WAYS: [Way; 2] = [Way::Beside, Way::One];/' $example
  cat >> $example <<'STUB'
struct Polled(Node);
impl Polled {
    fn new(_: impl Future<Output = Result<Node, velark_kit::Error>>) -> Result<Self, velark_kit::Error> {
        Err(velark_kit::Error::Closed)
    }
    fn poll(&mut self, _: Duration) -> Result<Option<Event>, velark_kit::Error> {
        Ok(None)
    }
    fn run<T>(&self, _: impl Future<Output = T>) -> T {
        unreachable!()
    }
    fn close(self) {}
}
impl std::ops::Deref for Polled {
    type Target = Node;
    fn deref(&self) -> &Node {
        &self.0
    }
}
STUB
  ;;
esac
