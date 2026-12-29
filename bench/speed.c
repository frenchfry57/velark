/* Round trips through velark_kit.h, both ends in this process with a thread each, as in the
 * coordinator's speed.c, and what they cost: context switches and CPU of the whole process. */
#define _GNU_SOURCE
#include "velark_kit.h"
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/resource.h>
#include <time.h>
#include <unistd.h>
#define MOST 20000
static int ck(int c) { if (c < 0) { fprintf(stderr, "%s\n", velark_error_text(c)); exit(1); } return c; }
static double us(clockid_t k) { struct timespec t; clock_gettime(k, &t); return t.tv_sec * 1e6 + t.tv_nsec / 1e3; }
static long switches(void) { struct rusage r; getrusage(RUSAGE_SELF, &r); return r.ru_nvcsw + r.ru_nivcsw; }
static int cmp(const void *a, const void *b) { double x = *(const double *)a, y = *(const double *)b; return (x > y) - (x < y); }
static double T[MOST];
static volatile int stop;
static void *serve(void *p) {
    velark_node *s = p; velark_kit_event e; uint64_t room; uint32_t m;
    while (!stop) {
        if (!ck(velark_node_next(s, 1000, &e))) continue;
        if (e.kind == VELARK_KIT_JOIN_REQUEST) ck(velark_node_admit(s, e.request, &room, &m));
        if (e.kind == VELARK_KIT_MESSAGE) ck(velark_room_send(s, e.room, e.data, e.len));
        if (e.kind == VELARK_KIT_CALL) ck(velark_node_answer(s, e.request, e.data, e.len));
    }
    return 0;
}
static void until(velark_node *n, uint32_t kind, velark_kit_event *e) { do { e->kind = 0; ck(velark_node_next(n, 1000, e)); } while (e->kind != kind); }
static void rounds(const char *name, velark_node *k, uint64_t room, int n, int pause) {
    velark_kit_event e; uint32_t rq; int i; long s; double c, b;
    s = switches(); c = us(CLOCK_PROCESS_CPUTIME_ID);
    for (i = 0; i < n; i++) {
        if (pause) usleep(pause);
        b = us(CLOCK_MONOTONIC);
        if (room) { ck(velark_room_send(k, room, "0123456789abcdef", 16)); until(k, VELARK_KIT_MESSAGE, &e); }
        else { ck(velark_node_call(k, 0, 1, "0123456789abcdef", 16, 1000, &rq)); until(k, VELARK_KIT_ANSWER, &e); }
        T[i] = us(CLOCK_MONOTONIC) - b;
    }
    s = switches() - s; c = us(CLOCK_PROCESS_CPUTIME_ID) - c;
    qsort(T, n, sizeof *T, cmp);
    printf("| %s | %.1f | %.1f | %.1f | %.1f | %.1f |\n", name, T[n / 2], T[n * 99 / 100], T[n * 999 / 1000], (double)s / n, c / n);
}
int main(void) {
    uint8_t ss[32], sk[32], cs[32], cp[32]; char at[64]; pthread_t t; uint32_t rq; int i; double b, c; long n;
    velark_node_config *f; velark_node *s, *k; velark_kit_event e; uint64_t room;
    ck(velark_key_generate(ss, sk)); ck(velark_key_generate(cs, cp));
    f = velark_node_config_new(ss); ck(velark_node_config_allow(f, cp)); ck(velark_node_listen(f, "127.0.0.1:0", &s)); velark_node_config_free(f);
    ck(velark_node_local_address(s, at, 64)); pthread_create(&t, 0, serve, s);
    f = velark_node_config_new(cs); ck(velark_node_connect(f, at, sk, &k)); velark_node_config_free(f);
    until(k, VELARK_KIT_CONNECTED, &e); ck(velark_node_join(k, "a", 1, 0, 0, &rq)); until(k, VELARK_KIT_JOINED, &e); room = e.room;
    printf("| C | p50 us | p99 us | p99.9 us | switches | CPU us |\n|---|--:|--:|--:|--:|--:|\n");
    rounds("warm-up", k, room, 500, 0);
    rounds("message", k, room, MOST, 0); rounds("call", k, 0, MOST, 0);
    rounds("message, every 5 ms", k, room, 1000, 5000); rounds("call, every 5 ms", k, 0, 1000, 5000);
    /* A game that draws for 16 ms and never waits for the network. */
    n = switches(); c = us(CLOCK_PROCESS_CPUTIME_ID);
    for (i = 0; i < 300; i++) { while (ck(velark_node_next(k, 0, &e))); usleep(16000); }
    printf("quiet, asking every 16 ms: %.1f switches and %.0f us CPU a second\n", (switches() - n) / 4.8, (us(CLOCK_PROCESS_CPUTIME_ID) - c) / 4.8);
    n = switches(); c = us(CLOCK_PROCESS_CPUTIME_ID); b = us(CLOCK_MONOTONIC);
    while (us(CLOCK_MONOTONIC) - b < 10e6) ck(velark_node_next(k, 1000, &e));
    printf("quiet, waiting: %.1f switches and %.0f us CPU a second\n", (switches() - n) / 10.0, (us(CLOCK_PROCESS_CPUTIME_ID) - c) / 10);
    stop = 1; pthread_join(t, 0); velark_node_free(k); velark_node_free(s);
    return 0;
}
