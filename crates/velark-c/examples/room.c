/* A server and a client of it in one program: a room, a value everybody has, and a call.
 * In a real one each has its own program and its own secret key. */
#include "velark_kit.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static int32_t check(int32_t result) {
    if (result < 0) {
        fprintf(stderr, "%s\n", velark_error_text(result));
        exit(1);
    }
    return result;
}

/* What a server does with an event. */
static void serve(velark_node *server, const velark_kit_event *event) {
    uint64_t room;
    uint32_t member;
    switch (event->kind) {
    case VELARK_KIT_JOIN_REQUEST:
        /* Look at event->key and the ticket in event->data here. */
        check(velark_node_admit(server, event->request, &room, &member));
        break;
    case VELARK_KIT_MESSAGE:
        printf("member %u says %.*s\n", (unsigned)event->member, (int)event->len, event->data);
        check(velark_room_send(server, event->room, "welcome", 7));
        break;
    case VELARK_KIT_CALL:
        check(velark_node_answer(server, event->request, event->data, event->len));
        break;
    default:
        break;
    }
}

/* Wait until this happens at the client, and serve meanwhile. */
static velark_kit_event until(velark_node *server, velark_node *client, uint32_t kind) {
    velark_kit_event event;
    int i;
    for (i = 0; i < 5000; i++) {
        while (check(velark_node_next(server, 0, &event)))
            serve(server, &event);
        if (check(velark_node_next(client, 1, &event)) && event.kind == kind)
            return event;
    }
    fprintf(stderr, "event %u did not come\n", (unsigned)kind);
    exit(1);
}

int main(void) {
    uint8_t server_secret[VELARK_KEY_BYTES], server_key[VELARK_KEY_BYTES];
    uint8_t client_secret[VELARK_KEY_BYTES], client_key[VELARK_KEY_BYTES];
    velark_node_config *config;
    velark_node *server, *client;
    velark_kit_event event;
    char address[64];
    uint64_t lobby, room;
    uint32_t request;

    check(velark_key_generate(server_secret, server_key));
    check(velark_key_generate(client_secret, client_key));

    config = velark_node_config_new(server_secret);
    check(velark_node_config_allow(config, client_key));
    check(velark_node_listen(config, "127.0.0.1:0", &server));
    velark_node_config_free(config);
    check(velark_node_local_address(server, address, sizeof address));
    /* It stays when nobody is there. Without this the first member makes the room, and the last
     * one ends it. */
    check(velark_node_open_room(server, "lobby", 5, &lobby));
    check(velark_room_set(server, lobby, 1, "round 1", 7));

    config = velark_node_config_new(client_secret);
    check(velark_node_connect(config, address, server_key, &client));
    velark_node_config_free(config);
    until(server, client, VELARK_KIT_CONNECTED);

    check(velark_node_join(client, "lobby", 5, NULL, 0, &request));
    room = until(server, client, VELARK_KIT_JOINED).room;
    event = until(server, client, VELARK_KIT_STATE);
    printf("item %u is %.*s\n", (unsigned)event.item, (int)event.len, event.data);

    check(velark_room_send(client, room, "hello", 5));
    event = until(server, client, VELARK_KIT_MESSAGE);
    printf("the server says %.*s\n", (int)event.len, event.data);

    check(velark_node_call(client, 0, 1, "ping", 4, 1000, &request));
    event = until(server, client, VELARK_KIT_ANSWER);
    if (event.request != request || event.len != 4 || memcmp(event.data, "ping", 4) != 0)
        return 1;
    printf("the call was answered\n");

    check(velark_room_close(server, lobby, 3));
    event = until(server, client, VELARK_KIT_REMOVED);
    printf("the room was closed with code %u\n", (unsigned)event.code);

    velark_node_free(client);
    velark_node_free(server);
    return 0;
}
