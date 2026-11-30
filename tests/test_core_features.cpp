/* SPDX-License-Identifier: MPL-2.0 */

// A compact integration suite intended as a quick check of libzmq's primary
// messaging patterns.  Keep transport addresses ephemeral or inproc so it is
// suitable for running from an IDE solution on a developer machine.

#include "../include/zmq.h"

#include <chrono>
#include <string.h>
#include <thread>

#include <unity.h>

static void *context;
static void *sockets[3];
static size_t socket_count;

void setUp ()
{
    context = zmq_ctx_new ();
    TEST_ASSERT_NOT_NULL (context);
}

static void *open_socket (int type)
{
    TEST_ASSERT_TRUE (socket_count < sizeof (sockets) / sizeof (sockets[0]));
    void *socket = zmq_socket (context, type);
    TEST_ASSERT_NOT_NULL (socket);
    sockets[socket_count++] = socket;
    const int timeout = 1000;
    const int linger = 0;
    TEST_ASSERT_EQUAL_INT (
      0, zmq_setsockopt (socket, ZMQ_LINGER, &linger, sizeof (linger)));
    TEST_ASSERT_EQUAL_INT (
      0, zmq_setsockopt (socket, ZMQ_SNDTIMEO, &timeout, sizeof (timeout)));
    TEST_ASSERT_EQUAL_INT (
      0, zmq_setsockopt (socket, ZMQ_RCVTIMEO, &timeout, sizeof (timeout)));
    return socket;
}

void tearDown ()
{
    while (socket_count)
        TEST_ASSERT_EQUAL_INT (0, zmq_close (sockets[--socket_count]));
    if (context)
        TEST_ASSERT_EQUAL_INT (0, zmq_ctx_term (context));
}

void test_inproc_multipart_message ()
{
    void *sender = open_socket (ZMQ_PAIR);
    void *receiver = open_socket (ZMQ_PAIR);

    TEST_ASSERT_EQUAL_INT (0, zmq_bind (sender, "inproc://core-multipart"));
    TEST_ASSERT_EQUAL_INT (0,
                           zmq_connect (receiver, "inproc://core-multipart"));

    TEST_ASSERT_EQUAL_INT (
      14, zmq_send (sender, "orders.created", 14, ZMQ_SNDMORE));
    TEST_ASSERT_EQUAL_INT (9, zmq_send (sender, "{\"id\":42}", 9, 0));

    char buffer[32] = {};
    TEST_ASSERT_EQUAL_INT (14, zmq_recv (receiver, buffer, sizeof (buffer), 0));
    TEST_ASSERT_EQUAL_STRING ("orders.created", buffer);
    int more = 0;
    size_t more_size = sizeof (more);
    TEST_ASSERT_EQUAL_INT (
      0, zmq_getsockopt (receiver, ZMQ_RCVMORE, &more, &more_size));
    TEST_ASSERT_EQUAL_INT (1, more);
    memset (buffer, 0, sizeof (buffer));
    TEST_ASSERT_EQUAL_INT (9, zmq_recv (receiver, buffer, sizeof (buffer), 0));
    TEST_ASSERT_EQUAL_STRING ("{\"id\":42}", buffer);
    TEST_ASSERT_EQUAL_INT (
      0, zmq_getsockopt (receiver, ZMQ_RCVMORE, &more, &more_size));
    TEST_ASSERT_EQUAL_INT (0, more);
}

void test_tcp_request_reply_roundtrip ()
{
    void *reply = open_socket (ZMQ_REP);
    char endpoint[256] = {};
    TEST_ASSERT_EQUAL_INT (0, zmq_bind (reply, "tcp://127.0.0.1:*"));
    size_t endpoint_size = sizeof (endpoint);
    TEST_ASSERT_EQUAL_INT (
      0, zmq_getsockopt (reply, ZMQ_LAST_ENDPOINT, endpoint, &endpoint_size));

    void *request = open_socket (ZMQ_REQ);
    TEST_ASSERT_EQUAL_INT (0, zmq_connect (request, endpoint));

    TEST_ASSERT_EQUAL_INT (12, zmq_send (request, "health-check", 12, 0));
    char buffer[32] = {};
    TEST_ASSERT_EQUAL_INT (12, zmq_recv (reply, buffer, sizeof (buffer), 0));
    TEST_ASSERT_EQUAL_STRING ("health-check", buffer);

    TEST_ASSERT_EQUAL_INT (2, zmq_send (reply, "ok", 2, 0));
    memset (buffer, 0, sizeof (buffer));
    TEST_ASSERT_EQUAL_INT (2, zmq_recv (request, buffer, sizeof (buffer), 0));
    TEST_ASSERT_EQUAL_STRING ("ok", buffer);
}

void test_pubsub_topic_filter ()
{
    void *publisher = open_socket (ZMQ_PUB);
    void *subscriber = open_socket (ZMQ_SUB);

    TEST_ASSERT_EQUAL_INT (0, zmq_bind (publisher, "inproc://core-pubsub"));
    TEST_ASSERT_EQUAL_INT (0, zmq_connect (subscriber, "inproc://core-pubsub"));
    TEST_ASSERT_EQUAL_INT (0, zmq_setsockopt (subscriber, ZMQ_SUBSCRIBE,
                                              "orders.", strlen ("orders.")));
    std::this_thread::sleep_for (std::chrono::milliseconds (100));

    TEST_ASSERT_EQUAL_INT (14, zmq_send (publisher, "orders.created", 14, 0));
    char buffer[32] = {};
    TEST_ASSERT_EQUAL_INT (14,
                           zmq_recv (subscriber, buffer, sizeof (buffer), 0));
    TEST_ASSERT_EQUAL_STRING ("orders.created", buffer);

    TEST_ASSERT_EQUAL_INT (16, zmq_send (publisher, "payments.created", 16, 0));
    zmq_pollitem_t item = {subscriber, 0, ZMQ_POLLIN, 0};
    TEST_ASSERT_EQUAL_INT (0, zmq_poll (&item, 1, 50));
    TEST_ASSERT_EQUAL_INT (0, item.revents);
}

void test_push_pull_delivery ()
{
    void *push = open_socket (ZMQ_PUSH);
    void *pull = open_socket (ZMQ_PULL);

    TEST_ASSERT_EQUAL_INT (0, zmq_bind (push, "inproc://core-push-pull"));
    TEST_ASSERT_EQUAL_INT (0, zmq_connect (pull, "inproc://core-push-pull"));
    TEST_ASSERT_EQUAL_INT (14, zmq_send (push, "background-job", 14, 0));
    char buffer[32] = {};
    TEST_ASSERT_EQUAL_INT (14, zmq_recv (pull, buffer, sizeof (buffer), 0));
    TEST_ASSERT_EQUAL_STRING ("background-job", buffer);
}

void test_router_addresses_two_dealers ()
{
    void *router = open_socket (ZMQ_ROUTER);
    void *dealers[] = {open_socket (ZMQ_DEALER), open_socket (ZMQ_DEALER)};
    const char ids[] = {'A', 'B'};
    const char *endpoint = "inproc://core-router";
    TEST_ASSERT_EQUAL_INT (0, zmq_bind (router, endpoint));

    char frame;
    for (int i = 0; i < 2; ++i) {
        TEST_ASSERT_EQUAL_INT (
          0, zmq_setsockopt (dealers[i], ZMQ_ROUTING_ID, &ids[i], 1));
        TEST_ASSERT_EQUAL_INT (0, zmq_connect (dealers[i], endpoint));
        TEST_ASSERT_EQUAL_INT (1, zmq_send (dealers[i], "?", 1, 0));
        TEST_ASSERT_EQUAL_INT (1, zmq_recv (router, &frame, 1, 0));
        TEST_ASSERT_EQUAL_INT (ids[i], frame);
        TEST_ASSERT_EQUAL_INT (1, zmq_recv (router, &frame, 1, 0));
        TEST_ASSERT_EQUAL_INT ('?', frame);
    }

    // Reply in reverse order to exercise selection by routing ID.
    for (int i = 1; i >= 0; --i) {
        TEST_ASSERT_EQUAL_INT (1, zmq_send (router, &ids[i], 1, ZMQ_SNDMORE));
        TEST_ASSERT_EQUAL_INT (1, zmq_send (router, &ids[i], 1, 0));
    }
    for (int i = 0; i < 2; ++i) {
        TEST_ASSERT_EQUAL_INT (1, zmq_recv (dealers[i], &frame, 1, 0));
        TEST_ASSERT_EQUAL_INT (ids[i], frame);
    }
}

void test_reqrep_recovers_after_out_of_turn_send ()
{
    void *rep = open_socket (ZMQ_REP);
    void *req = open_socket (ZMQ_REQ);
    const char *endpoint = "inproc://core-reqrep-state";
    TEST_ASSERT_EQUAL_INT (0, zmq_bind (rep, endpoint));
    TEST_ASSERT_EQUAL_INT (0, zmq_connect (req, endpoint));

    TEST_ASSERT_EQUAL_INT (-1, zmq_send (rep, "!", 1, ZMQ_DONTWAIT));
    TEST_ASSERT_EQUAL_INT (EFSM, zmq_errno ());
    TEST_ASSERT_EQUAL_INT (1, zmq_send (req, "?", 1, 0));
    TEST_ASSERT_EQUAL_INT (-1, zmq_send (req, "X", 1, ZMQ_DONTWAIT));
    TEST_ASSERT_EQUAL_INT (EFSM, zmq_errno ());

    char frame;
    TEST_ASSERT_EQUAL_INT (1, zmq_recv (rep, &frame, 1, 0));
    TEST_ASSERT_EQUAL_INT ('?', frame);
    TEST_ASSERT_EQUAL_INT (1, zmq_send (rep, "!", 1, 0));
    TEST_ASSERT_EQUAL_INT (1, zmq_recv (req, &frame, 1, 0));
    TEST_ASSERT_EQUAL_INT ('!', frame);
}

void test_poll_readiness_clears_after_receive ()
{
    void *push = open_socket (ZMQ_PUSH);
    void *pull = open_socket (ZMQ_PULL);
    const char *endpoint = "inproc://core-poll";
    TEST_ASSERT_EQUAL_INT (0, zmq_bind (pull, endpoint));
    TEST_ASSERT_EQUAL_INT (0, zmq_connect (push, endpoint));

    char frame;
    zmq_pollitem_t item = {pull, 0, ZMQ_POLLIN, 0};
    TEST_ASSERT_EQUAL_INT (0, zmq_poll (&item, 1, 0));
    TEST_ASSERT_EQUAL_INT (-1, zmq_recv (pull, &frame, 1, ZMQ_DONTWAIT));
    TEST_ASSERT_EQUAL_INT (EAGAIN, zmq_errno ());

    TEST_ASSERT_EQUAL_INT (1, zmq_send (push, "x", 1, 0));
    TEST_ASSERT_EQUAL_INT (1, zmq_poll (&item, 1, 1000));
    TEST_ASSERT_EQUAL_INT (ZMQ_POLLIN, item.revents);
    TEST_ASSERT_EQUAL_INT (1, zmq_recv (pull, &frame, 1, ZMQ_DONTWAIT));
    TEST_ASSERT_EQUAL_INT ('x', frame);
    TEST_ASSERT_EQUAL_INT (0, zmq_poll (&item, 1, 0));
    TEST_ASSERT_EQUAL_INT (0, item.revents);
}

void test_msg_recv_empty_and_binary_frames ()
{
    void *sender = open_socket (ZMQ_PAIR);
    void *receiver = open_socket (ZMQ_PAIR);
    const char *endpoint = "inproc://core-binary";
    TEST_ASSERT_EQUAL_INT (0, zmq_bind (sender, endpoint));
    TEST_ASSERT_EQUAL_INT (0, zmq_connect (receiver, endpoint));

    const unsigned char payload[] = {0x00, 0xff, 0x00, 0x7f};
    TEST_ASSERT_EQUAL_INT (0, zmq_send (sender, NULL, 0, ZMQ_SNDMORE));
    TEST_ASSERT_EQUAL_INT (sizeof (payload),
                           zmq_send (sender, payload, sizeof (payload), 0));

    zmq_msg_t msg;
    TEST_ASSERT_EQUAL_INT (0, zmq_msg_init (&msg));
    TEST_ASSERT_EQUAL_INT (0, zmq_msg_recv (&msg, receiver, 0));
    TEST_ASSERT_EQUAL_INT (0, zmq_msg_size (&msg));
    TEST_ASSERT_EQUAL_INT (1, zmq_msg_more (&msg));
    TEST_ASSERT_EQUAL_INT (sizeof (payload), zmq_msg_recv (&msg, receiver, 0));
    TEST_ASSERT_EQUAL_INT (sizeof (payload), zmq_msg_size (&msg));
    TEST_ASSERT_EQUAL_MEMORY (payload, zmq_msg_data (&msg), sizeof (payload));
    TEST_ASSERT_EQUAL_INT (0, zmq_msg_more (&msg));
    TEST_ASSERT_EQUAL_INT (0, zmq_msg_close (&msg));
}

void test_context_shutdown_returns_eterm ()
{
    void *pull = open_socket (ZMQ_PULL);
    TEST_ASSERT_EQUAL_INT (0, zmq_ctx_shutdown (context));

    char frame;
    TEST_ASSERT_EQUAL_INT (-1, zmq_recv (pull, &frame, 1, 0));
    TEST_ASSERT_EQUAL_INT (ETERM, zmq_errno ());
    void *late_socket = zmq_socket (context, ZMQ_PUSH);
    if (late_socket)
        sockets[socket_count++] = late_socket;
    TEST_ASSERT_NULL (late_socket);
    TEST_ASSERT_EQUAL_INT (ETERM, zmq_errno ());
}

int main ()
{
    UNITY_BEGIN ();
    RUN_TEST (test_inproc_multipart_message);
    RUN_TEST (test_tcp_request_reply_roundtrip);
    RUN_TEST (test_pubsub_topic_filter);
    RUN_TEST (test_push_pull_delivery);
    RUN_TEST (test_router_addresses_two_dealers);
    RUN_TEST (test_reqrep_recovers_after_out_of_turn_send);
    RUN_TEST (test_poll_readiness_clears_after_receive);
    RUN_TEST (test_msg_recv_empty_and_binary_frames);
    RUN_TEST (test_context_shutdown_returns_eterm);
    return UNITY_END ();
}
