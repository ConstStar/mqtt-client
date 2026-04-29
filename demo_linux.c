#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <unistd.h>
#include <signal.h>
#include <sys/socket.h>
#include <sys/select.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <netdb.h>
#include <errno.h>
#include <time.h>

#include "mqtt.h"

/* 配置参数 */
#define MQTT_BROKER_ADDR    "broker.emqx.io"    /* 公共测试服务器 */
#define MQTT_BROKER_PORT    1883
#define MQTT_CLIENT_ID      "mqtt_demo_client"
#define MQTT_KEEPALIVE      30                  /* 秒 */
#define SELECT_TIMEOUT_SEC  1                   /* select 超时时间(秒) */

/* 全局变量 */
static mqtt_broker_handle_t g_broker;
static int g_sock = -1;
static volatile int g_running = 1;

/* 信号处理函数 */
static void signal_handler(int sig) {
    if (sig == SIGINT || sig == SIGTERM) {
        g_running = 0;
    }
}

/* ---------- 网络发送回调 (供 LibMqtt 调用) ---------- */
static int socket_send(int sock, const void* buf, unsigned int count) {
    return send(sock, buf, count, MSG_NOSIGNAL);
}

/* ---------- 从 socket 读取一个完整的 MQTT 报文 ---------- */
static int recv_mqtt_packet(uint8_t* buf, int buf_size) {
    int total = 0;
    int ret;

    /* 至少读取 2 字节 (固定报头) */
    ret = recv(g_sock, buf, 2, 0);
    if (ret <= 0) return ret;
    total += ret;

    /* 继续读取剩余长度字段 (直到最高位为0) */
    while ((buf[total-1] & 0x80) && total < 5) {
        ret = recv(g_sock, buf + total, 1, 0);
        if (ret <= 0) return ret;
        total += ret;
    }

    /* 计算剩余长度并读取剩余数据 */
    uint16_t rem_len = mqtt_parse_rem_len(buf);
    int header_len = 1 + mqtt_num_rem_len_bytes(buf);
    int packet_len = header_len + rem_len;

    if (packet_len > buf_size) {
        fprintf(stderr, "Packet too large: %d > %d\n", packet_len, buf_size);
        return -1;
    }

    while (total < packet_len) {
        ret = recv(g_sock, buf + total, packet_len - total, 0);
        if (ret <= 0) return ret;
        total += ret;
    }

    return total;
}

/* ---------- 连接到 Broker ---------- */
static int connect_broker(const char* host, uint16_t port) {
    struct sockaddr_in addr;
    struct hostent* he;

    he = gethostbyname(host);
    if (!he) {
        fprintf(stderr, "DNS resolve failed for %s\n", host);
        return -1;
    }

    g_sock = socket(AF_INET, SOCK_STREAM, 0);
    if (g_sock < 0) {
        perror("socket");
        return -1;
    }

    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    memcpy(&addr.sin_addr, he->h_addr_list[0], he->h_length);

    if (connect(g_sock, (struct sockaddr*)&addr, sizeof(addr)) < 0) {
        perror("connect");
        close(g_sock);
        g_sock = -1;
        return -1;
    }

    printf("Connected to %s:%d\n", host, port);
    return 0;
}

/* ---------- 初始化 MQTT 并发送 CONNECT ---------- */
static int mqtt_handshake(void) {
    if (mqtt_init(&g_broker, MQTT_CLIENT_ID, strlen(MQTT_CLIENT_ID)) != 1) {
        fprintf(stderr, "mqtt_init failed\n");
        return -1;
    }

    mqtt_set_alive(&g_broker, MQTT_KEEPALIVE);
    g_broker.send_callback = socket_send;
    g_broker.mqtt_comm = g_sock;

    if (mqtt_connect(&g_broker) != 1) {
        fprintf(stderr, "mqtt_connect failed\n");
        return -1;
    }

    printf("CONNECT sent, waiting for CONNACK...\n");

    // 等待 CONNACK 报文（超时 5 秒）
    uint8_t buf[256];
    fd_set readfds;
    struct timeval tv;
    FD_ZERO(&readfds);
    FD_SET(g_sock, &readfds);
    tv.tv_sec = 5;
    tv.tv_usec = 0;
    int ret = select(g_sock + 1, &readfds, NULL, NULL, &tv);
    if (ret <= 0) {
        fprintf(stderr, "Timeout or error waiting for CONNACK\n");
        return -1;
    }
    int len = recv_mqtt_packet(buf, sizeof(buf));
    if (len <= 0) {
        fprintf(stderr, "Failed to receive CONNACK\n");
        return -1;
    }
    uint8_t type = MQTTParseMessageType(buf);
    if (type != MQTT_MSG_CONNACK) {
        fprintf(stderr, "Expected CONNACK, got %02X\n", type);
        return -1;
    }
    printf("CONNACK received\n");
    return 0;
}

/* ---------- 订阅主题 ---------- */
static int subscribe_topic(const char* topic) {
    uint16_t msg_id;
    if (mqtt_subscribe(&g_broker, topic, strlen(topic), 1, &msg_id) != 1) {
        fprintf(stderr, "Subscribe to '%s' failed\n", topic);
        return -1;
    }
    printf("Subscribed to '%s' (msg_id=%u)\n", topic, msg_id);
    return 0;
}

/* ---------- 处理接收到的 MQTT 报文 ---------- */
static void handle_mqtt_packet(const uint8_t* buf, int len) {
    uint8_t type = MQTTParseMessageType(buf);
    (void)len;

    switch (type) {
        case MQTT_MSG_CONNACK:
            printf("<<< CONNACK received\n");
            break;

        case MQTT_MSG_PUBLISH: {
            uint8_t topic_buf[128] = {0};
            uint8_t msg_buf[256] = {0};
            uint16_t topic_len = mqtt_parse_pub_topic(buf, topic_buf);
            uint16_t msg_len = mqtt_parse_publish_msg(buf, msg_buf);

            printf("<<< PUBLISH  topic='%.*s'  payload='%.*s'\n",
                   topic_len, topic_buf, msg_len, msg_buf);

            uint8_t qos = MQTTParseMessageQos(buf);
            if (qos == 1) {
                uint16_t msg_id = mqtt_parse_msg_id(buf);
                mqtt_pub_ack(&g_broker, msg_id, MQTT_ACK_TYPE_PUBACK);
                printf(">>> PUBACK sent (msg_id=%u)\n", msg_id);
            }
            break;
        }

        case MQTT_MSG_PINGREQ:
            printf("<<< PINGREQ received, sending PINGRESP\n");
            mqtt_pingresp(&g_broker);
            break;

        case MQTT_MSG_PINGRESP:
            printf("<<< PINGRESP received\n");
            break;

        case MQTT_MSG_SUBACK:
            printf("<<< SUBACK received\n");
            break;

        case MQTT_MSG_UNSUBACK:
            printf("<<< UNSUBACK received\n");
            break;

        default:
            printf("<<< Received packet type: 0x%02X\n", type);
            break;
    }
}

/* ---------- 主动发布消息 (从标准输入获取) ---------- */
static void publish_from_input(const char* input) {
    char topic[64];
    char payload[128];
    if (sscanf(input, "%63s %127[^\n]", topic, payload) != 2) {
        printf("Usage: <topic> <payload>\n");
        return;
    }

    if (mqtt_publish(&g_broker,
                     topic, strlen(topic),
                     payload, strlen(payload),
                     FALSE, FALSE, 1, NULL) != 1) {
        printf("Publish failed\n");
    } else {
        printf(">>> PUBLISH sent to '%s'\n", topic);
    }
}

/* ---------- 主事件循环 ---------- */
static void event_loop(void) {
    fd_set readfds;
    struct timeval tv;
    uint8_t recv_buf[1024];
    time_t last_ping = time(NULL);

    printf("\nEntering event loop. Type '<topic> <payload>' to publish.\n");
    printf("Example: test/hello \"Hello MQTT\"\n\n");

    while (g_running) {
        FD_ZERO(&readfds);
        FD_SET(g_sock, &readfds);
        FD_SET(STDIN_FILENO, &readfds);

        tv.tv_sec = SELECT_TIMEOUT_SEC;
        tv.tv_usec = 0;

        int maxfd = (g_sock > STDIN_FILENO) ? g_sock : STDIN_FILENO;
        int ret = select(maxfd + 1, &readfds, NULL, NULL, &tv);
        if (ret < 0) {
            if (errno == EINTR) continue;
            perror("select");
            break;
        }

        /* 处理 socket 可读事件 */
        if (FD_ISSET(g_sock, &readfds)) {
            int len = recv_mqtt_packet(recv_buf, sizeof(recv_buf));
            if (len <= 0) {
                printf("Connection closed or error\n");
                break;
            }
            handle_mqtt_packet(recv_buf, len);
        }

        /* 处理标准输入 (主动发布) */
        if (FD_ISSET(STDIN_FILENO, &readfds)) {
            char input[256];
            if (fgets(input, sizeof(input), stdin)) {
                input[strcspn(input, "\n")] = '\0';
                publish_from_input(input);
            }
        }

        /* 周期性发送 PINGREQ */
        time_t now = time(NULL);
        if (now - last_ping >= MQTT_KEEPALIVE / 2) {
            mqtt_pingreq(&g_broker);
            printf(">>> PINGREQ sent\n");
            last_ping = now;
        }
    }
}

/* ---------- 清理资源 ---------- */
static void cleanup(void) {
    if (g_sock >= 0) {
        mqtt_disconnect(&g_broker);
        close(g_sock);
        g_sock = -1;
    }
    printf("Demo exited.\n");
}

/* ---------- 主函数 ---------- */
int main(void) {
    signal(SIGINT, signal_handler);
    signal(SIGTERM, signal_handler);

    if (connect_broker(MQTT_BROKER_ADDR, MQTT_BROKER_PORT) != 0) {
        cleanup();
        return 1;
    }

    if (mqtt_handshake() != 0) {
        cleanup();
        return 1;
    }

    /* 订阅一个测试主题 (使用通配符) */
    subscribe_topic("test/+/demo");

    event_loop();

    cleanup();
    return 0;
}