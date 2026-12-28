/* Send a large file and ask questions meanwhile. A server and a client of it in one program, but
 * in a real one each has its own program and its own secret key.
 *
 *     ./file [megabytes]
 *
 * Reading and writing a real file goes where fill and take are. */
#include "velark_kit.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#define PART 65536

static int32_t check(int32_t result) {
    if (result < 0) {
        fprintf(stderr, "%s\n", velark_error_text(result));
        exit(1);
    }
    return result;
}
/* Stands for a file: the byte at each place. */
static uint8_t byte_at(size_t place) { return (uint8_t)(place * 31 ^ place >> 9); }

static void fill(uint8_t *part, size_t from, size_t len) {
    size_t i;
    for (i = 0; i < len; i++)
        part[i] = byte_at(from + i);
}
static void take(const uint8_t *data, size_t from, size_t len) {
    size_t i;
    for (i = 0; i < len; i++)
        if (data[i] != byte_at(from + i)) {
            fprintf(stderr, "byte %lu is wrong\n", (unsigned long)(from + i));
            exit(1);
        }
}

/* What we send. `part` holds what comes next, and `used` of it has gone. */
struct sending {
    uint32_t pipe;
    size_t size, filled, len, used;
    uint8_t part[PART];
};
static void send_more(velark_node *node, struct sending *s) {
    for (;;) {
        size_t taken;
        if (s->used == s->len) {
            if (s->filled == s->size) {
                check(velark_pipe_finish(node, s->pipe));
                return;
            }
            s->len = s->size - s->filled < PART ? s->size - s->filled : PART;
            s->used = 0;
            fill(s->part, s->filled, s->len);
            s->filled += s->len;
        }
        check(velark_pipe_write(node, s->pipe, s->part + s->used, s->len - s->used, &taken));
        s->used += taken;
        if (s->used < s->len)
            return; /* Full. VELARK_KIT_PIPE_WRITABLE says when to go on. */
    }
}

int main(int count, char **words) {
    static struct sending sending;
    uint8_t server_secret[VELARK_KEY_BYTES], server_key[VELARK_KEY_BYTES];
    uint8_t client_secret[VELARK_KEY_BYTES], client_key[VELARK_KEY_BYTES];
    velark_node_config *config;
    velark_node *server, *client;
    velark_kit_event event;
    char address[64];
    size_t got = 0;
    uint32_t request;
    unsigned answers = 0;
    int sent = 0, complete = 0;
    time_t begun;

    sending.size = (size_t)(count > 1 ? atoi(words[1]) : 20) * 1000000;
    check(velark_key_generate(server_secret, server_key));
    check(velark_key_generate(client_secret, client_key));
    config = velark_node_config_new(server_secret);
    check(velark_node_config_allow(config, client_key));
    check(velark_node_listen(config, "127.0.0.1:0", &server));
    velark_node_config_free(config);
    check(velark_node_local_address(server, address, sizeof address));
    config = velark_node_config_new(client_secret);
    check(velark_node_connect(config, address, server_key, &client));
    velark_node_config_free(config);

    begun = time(NULL);
    while (!sent || !complete) {
        if (time(NULL) - begun > 300) {
            fprintf(stderr, "it takes too long\n");
            return 1;
        }
        if (check(velark_node_next(client, 0, &event))) {
            switch (event.kind) {
            case VELARK_KIT_CONNECTED:
                check(velark_node_open_pipe(client, 0, "numbers.bin", 11, &sending.pipe));
                send_more(client, &sending);
                check(velark_node_call(client, 0, 1, "?", 1, 5000, &request));
                break;
            case VELARK_KIT_PIPE_WRITABLE:
                send_more(client, &sending);
                break;
            case VELARK_KIT_ANSWER:
                answers++;
                if (!sent)
                    check(velark_node_call(client, 0, 1, "?", 1, 5000, &request));
                break;
            case VELARK_KIT_PIPE_ENDED:
                check(event.error);
                sent = 1;
                break;
            case VELARK_KIT_CALL_FAILED:
            case VELARK_KIT_ENDED:
                check(event.error);
                return 1;
            default:
                break;
            }
        }
        if (check(velark_node_next(server, 0, &event))) {
            switch (event.kind) {
            case VELARK_KIT_PIPE_OFFERED:
                printf("a file: %.*s\n", (int)event.len, event.data);
                check(velark_pipe_accept(server, event.request));
                break;
            case VELARK_KIT_PIPE_DATA:
                take(event.data, got, event.len);
                got += event.len;
                break;
            case VELARK_KIT_PIPE_ENDED:
                check(event.error);
                complete = 1;
                break;
            case VELARK_KIT_CALL:
                check(velark_node_answer(server, event.request, event.data, event.len));
                break;
            default:
                break;
            }
        }
    }
    if (got != sending.size) {
        fprintf(stderr, "only %lu bytes came\n", (unsigned long)got);
        return 1;
    }
    printf("%lu bytes arrived, and %s calls were answered meanwhile\n", (unsigned long)got,
           answers > 10 ? "many" : "few");
    velark_node_free(client);
    velark_node_free(server);
    return 0;
}
