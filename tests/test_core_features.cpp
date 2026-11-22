/* SPDX-License-Identifier: MPL-2.0 */

// A compact integration suite intended as a quick check of libzmq's primary
// messaging patterns.  Keep transport addresses ephemeral or inproc so it is
// suitable for running from an IDE solution on a developer machine.

#include "../include/zmq.h"

#include <chrono>
#include <string.h>
#include <thread>

#include <unity.h>

void setUp () {}
void tearDown () {}

void test_inproc_multipart_message ()
{
    void *context = zmq_ctx_new ();
    TEST_ASSERT_NOT_NULL (context);
    void *sender = zmq_socket (context, ZMQ_PAIR);
    void *receiver = zmq_socket (context, ZMQ_PAIR);
    TEST_ASSERT_NOT_NULL (sender);
    TEST_ASSERT_NOT_NULL (receiver);

    TEST_ASSERT_EQUAL_INT (0, zmq_bind (sender, "inproc://core-multipart"));
    TEST_ASSERT_EQUAL_INT (0, zmq_connect (receiver, "inproc://core-multipart"));

    TEST_ASSERT_EQUAL_INT (14,
                           zmq_send (sender, "orders.created", 14, ZMQ_SNDMORE));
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

    TEST_ASSERT_EQUAL_INT (0, zmq_close (receiver));
    TEST_ASSERT_EQUAL_INT (0, zmq_close (sender));
    TEST_ASSERT_EQUAL_INT (0, zmq_ctx_term (context));
}

void test_tcp_request_reply_roundtrip ()
{
    void *context = zmq_ctx_new ();
    TEST_ASSERT_NOT_NULL (context);
    void *reply = zmq_socket (context, ZMQ_REP);
    TEST_ASSERT_NOT_NULL (reply);
    char endpoint[256] = {};
    TEST_ASSERT_EQUAL_INT (0, zmq_bind (reply, "tcp://127.0.0.1:*"));
    size_t endpoint_size = sizeof (endpoint);
    TEST_ASSERT_EQUAL_INT (
      0, zmq_getsockopt (reply, ZMQ_LAST_ENDPOINT, endpoint, &endpoint_size));

    void *request = zmq_socket (context, ZMQ_REQ);
    TEST_ASSERT_NOT_NULL (request);
    TEST_ASSERT_EQUAL_INT (0, zmq_connect (request, endpoint));

    TEST_ASSERT_EQUAL_INT (12, zmq_send (request, "health-check", 12, 0));
    char buffer[32] = {};
    TEST_ASSERT_EQUAL_INT (12, zmq_recv (reply, buffer, sizeof (buffer), 0));
    TEST_ASSERT_EQUAL_STRING ("health-check", buffer);
    TEST_ASSERT_EQUAL_INT (2, zmq_send (reply, "ok", 2, 0));
    memset (buffer, 0, sizeof (buffer));
    TEST_ASSERT_EQUAL_INT (2, zmq_recv (request, buffer, sizeof (buffer), 0));
    TEST_ASSERT_EQUAL_STRING ("ok", buffer);

    TEST_ASSERT_EQUAL_INT (0, zmq_close (request));
    TEST_ASSERT_EQUAL_INT (0, zmq_close (reply));
    TEST_ASSERT_EQUAL_INT (0, zmq_ctx_term (context));
}

void test_pubsub_topic_filter ()
{
    void *context = zmq_ctx_new ();
    TEST_ASSERT_NOT_NULL (context);
    void *publisher = zmq_socket (context, ZMQ_PUB);
    void *subscriber = zmq_socket (context, ZMQ_SUB);
    TEST_ASSERT_NOT_NULL (publisher);
    TEST_ASSERT_NOT_NULL (subscriber);

    TEST_ASSERT_EQUAL_INT (0, zmq_bind (publisher, "inproc://core-pubsub"));
    TEST_ASSERT_EQUAL_INT (0, zmq_connect (subscriber, "inproc://core-pubsub"));
    TEST_ASSERT_EQUAL_INT (
      0, zmq_setsockopt (subscriber, ZMQ_SUBSCRIBE, "orders.", strlen ("orders.")));
    std::this_thread::sleep_for (std::chrono::milliseconds (100));

    TEST_ASSERT_EQUAL_INT (14, zmq_send (publisher, "orders.created", 14, 0));
    char buffer[32] = {};
    TEST_ASSERT_EQUAL_INT (14,
                           zmq_recv (subscriber, buffer, sizeof (buffer), 0));
    TEST_ASSERT_EQUAL_STRING ("orders.created", buffer);

    TEST_ASSERT_EQUAL_INT (16,
                           zmq_send (publisher, "payments.created", 16, 0));
    zmq_pollitem_t item = {subscriber, 0, ZMQ_POLLIN, 0};
    TEST_ASSERT_EQUAL_INT (0, zmq_poll (&item, 1, 50));
    TEST_ASSERT_EQUAL_INT (0, item.revents);

    TEST_ASSERT_EQUAL_INT (0, zmq_close (subscriber));
    TEST_ASSERT_EQUAL_INT (0, zmq_close (publisher));
    TEST_ASSERT_EQUAL_INT (0, zmq_ctx_term (context));
}

void test_push_pull_delivery ()
{
    void *context = zmq_ctx_new ();
    TEST_ASSERT_NOT_NULL (context);
    void *push = zmq_socket (context, ZMQ_PUSH);
    void *pull = zmq_socket (context, ZMQ_PULL);
    TEST_ASSERT_NOT_NULL (push);
    TEST_ASSERT_NOT_NULL (pull);

    TEST_ASSERT_EQUAL_INT (0, zmq_bind (push, "inproc://core-push-pull"));
    TEST_ASSERT_EQUAL_INT (0, zmq_connect (pull, "inproc://core-push-pull"));
    TEST_ASSERT_EQUAL_INT (14, zmq_send (push, "background-job", 14, 0));
    char buffer[32] = {};
    TEST_ASSERT_EQUAL_INT (14, zmq_recv (pull, buffer, sizeof (buffer), 0));
    TEST_ASSERT_EQUAL_STRING ("background-job", buffer);

    TEST_ASSERT_EQUAL_INT (0, zmq_close (pull));
    TEST_ASSERT_EQUAL_INT (0, zmq_close (push));
    TEST_ASSERT_EQUAL_INT (0, zmq_ctx_term (context));
}

int main ()
{
    UNITY_BEGIN ();
    RUN_TEST (test_inproc_multipart_message);
    RUN_TEST (test_tcp_request_reply_roundtrip);
    RUN_TEST (test_pubsub_topic_filter);
    RUN_TEST (test_push_pull_delivery);
    return UNITY_END ();
}
