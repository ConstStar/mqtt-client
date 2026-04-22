#define _MQTT_C_

#include <string.h>
#include "mqtt.h"

/* 计算剩余长度字段的字节数 */
uint8_t mqtt_num_rem_len_bytes(const uint8_t* buf) {
    uint8_t num_bytes = 1;

    if ((buf[1] & 0x80) == 0x80) {
        num_bytes++;
        if ((buf[2] & 0x80) == 0x80) {
            num_bytes++;
            if ((buf[3] & 0x80) == 0x80) {
                num_bytes++;
            }
        }
    }
    return num_bytes;
}

/* 解析剩余长度值 */
uint16_t mqtt_parse_rem_len(const uint8_t* buf) {
    uint16_t multiplier = 1;
    uint16_t value = 0;
    uint8_t digit;

    buf++;  /* 跳过固定报头的第一个字节 */

    do {
        digit = *buf;
        value += (digit & 127) * multiplier;
        multiplier *= 128;
        buf++;
    } while ((digit & 128) != 0);

    return value;
}

/* 计算报文总长度 */
uint16_t mqtt_message_len(const uint8_t* buf) {
    return 1 + mqtt_num_rem_len_bytes(buf) + mqtt_parse_rem_len(buf);
}

/* 解析报文标识符 */
uint16_t mqtt_parse_msg_id(const uint8_t* buf) {
    uint8_t type = MQTTParseMessageType(buf);
    uint8_t qos = MQTTParseMessageQos(buf);
    uint16_t id = 0;

    if (type >= MQTT_MSG_PUBLISH && type <= MQTT_MSG_UNSUBACK) {
        if (type == MQTT_MSG_PUBLISH) {
            if (qos != 0) {
                uint8_t rlb = mqtt_num_rem_len_bytes(buf);
                uint8_t offset = *(buf + 1 + rlb) << 8;
                offset |= *(buf + 1 + rlb + 1);
                offset += (1 + rlb + 2);
                id = *(buf + offset) << 8;
                id |= *(buf + offset + 1);
            }
        } else {
            uint8_t rlb = mqtt_num_rem_len_bytes(buf);
            id = *(buf + 1 + rlb) << 8;
            id |= *(buf + 1 + rlb + 1);
        }
    }
    return id;
}

/* 解析 PUBLISH 报文主题内容 */
uint16_t mqtt_parse_pub_topic(const uint8_t* buf, uint8_t* topic) {
    const uint8_t* ptr;
    uint16_t topic_len = mqtt_parse_pub_topic_ptr(buf, &ptr);

    if (topic_len != 0 && ptr != NULL) {
        memcpy(topic, ptr, topic_len);
    }
    return topic_len;
}

/* 获取 PUBLISH 报文主题指针 */
uint16_t mqtt_parse_pub_topic_ptr(const uint8_t* buf, const uint8_t** topic_ptr) {
    uint16_t len = 0;

    if (MQTTParseMessageType(buf) == MQTT_MSG_PUBLISH) {
        uint8_t rlb = mqtt_num_rem_len_bytes(buf);
        len = *(buf + 1 + rlb) << 8;
        len |= *(buf + 1 + rlb + 1);
        *topic_ptr = (buf + (1 + rlb + 2));
    } else {
        *topic_ptr = NULL;
    }
    return len;
}

/* 解析 PUBLISH 报文消息内容 */
uint16_t mqtt_parse_publish_msg(const uint8_t* buf, uint8_t* msg) {
    const uint8_t* ptr;
    uint16_t msg_len = mqtt_parse_pub_msg_ptr(buf, &ptr);

    if (msg_len != 0 && ptr != NULL) {
        memcpy(msg, ptr, msg_len);
    }
    return msg_len;
}

/* 获取 PUBLISH 报文消息内容指针 */
uint16_t mqtt_parse_pub_msg_ptr(const uint8_t* buf, const uint8_t** msg_ptr) {
    uint16_t len = 0;

    if (MQTTParseMessageType(buf) == MQTT_MSG_PUBLISH) {
        uint8_t rlb = mqtt_num_rem_len_bytes(buf);
        uint8_t offset = (*(buf + 1 + rlb)) << 8;
        offset |= *(buf + 1 + rlb + 1);
        offset += (1 + rlb + 2);

        if (MQTTParseMessageQos(buf)) {
            offset += 2;
        }

        *msg_ptr = (buf + offset);
        len = mqtt_parse_rem_len(buf) - (offset - (rlb + 1));
    } else {
        *msg_ptr = NULL;
    }
    return len;
}

/* 初始化连接句柄 */
int8_t mqtt_init(mqtt_broker_handle_t* broker, const char* client_id, const uint16_t client_id_len) {
    if (broker == NULL) {
        return -2;
    }

    broker->keep_alive = 300;
    broker->seq = 1;
    memset(broker->client_id, 0, sizeof(broker->client_id));
    memset(broker->username, 0, sizeof(broker->username));
    memset(broker->password, 0, sizeof(broker->password));

    if (client_id) {
        if ((client_id_len + 1) > sizeof(broker->client_id)) {
            return -2;
        }
        memcpy(broker->client_id, client_id, client_id_len);
        broker->client_id[client_id_len] = '\0';
    } else {
        broker->client_id[0] = '\0';
    }

    broker->send_callback = NULL;
    broker->mqtt_comm = (SOCKET)NULL;
    broker->clean_session = TRUE;
    broker->will_flag = FALSE;
    broker->will_qos = 0;
    broker->will_retain = FALSE;

    return 1;
}

/* 设置认证信息 */
int8_t mqtt_init_auth(mqtt_broker_handle_t* broker, const char* username, const char* password) {
    if ((broker == NULL) || (username == NULL) || (password == NULL)) {
        return -2;
    }

    const uint32_t username_len = strlen(username);
    const uint32_t password_len = strlen(password);

    if (((username_len + 1) > sizeof(broker->username)) ||
        ((password_len + 1) > sizeof(broker->password))) {
        return -2;
    }

    memcpy(broker->username, username, username_len + 1);
    memcpy(broker->password, password, password_len + 1);

    return 1;
}

/* 设置保持连接时间 */
void mqtt_set_alive(mqtt_broker_handle_t* broker, uint16_t alive) {
    broker->keep_alive = alive;
}

/* 连接至 Broker */
int8_t mqtt_connect(mqtt_broker_handle_t* broker) {
    if ((broker == NULL) || (broker->send_callback == NULL) || (broker->mqtt_comm == (SOCKET)NULL)) {
        return -2;
    }

    const uint32_t client_id_len = strlen(broker->client_id);
    const uint32_t username_len = strlen(broker->username);
    const uint32_t password_len = strlen(broker->password);

    if (client_id_len > 65535 || username_len > 65535 || password_len > 65535) {
        return -2;
    }
    if ((client_id_len == 0) && (broker->clean_session != TRUE)) {
        return -2;
    }
    if (broker->will_qos > 3) {
        return -2;
    }

    /* 计算有效载荷长度 */
    uint16_t payload_len = client_id_len + 2; /* 2 字节长度字段 */
    if (username_len) {
        payload_len += username_len + 2;
    }
    if (password_len) {
        payload_len += password_len + 2;
    }

    const uint32_t remain_length = 10 + payload_len; /* 可变报头 10 字节 + 有效载荷 */

    /* ---------- 1. 固定报头 ---------- */
    /* 第1字节：高4位报文类型（CONNECT=1），低4位保留为0 */
    /* 第2字节起：剩余长度（变长编码），这里只处理剩余长度<128和<16383的情况 */
    if (remain_length <= 127) {
        uint8_t fixed_header[2] = {
            (1 << 4),                           /* 第1字节：类型1，保留位0 */
            (uint8_t)(remain_length & 0x7F)     /* 第2字节：剩余长度<128，最高位为0 */
        };
        if (broker->send_callback(broker->mqtt_comm, fixed_header, 2) != 2) {
            return -1;
        }
    } else if (remain_length <= 16383) {
        uint8_t fixed_header[3] = {
            (1 << 4),                                   /* 第1字节：类型1，保留位0 */
            (uint8_t)((remain_length % 128) | 0x80),    /* 第2字节：剩余长度低7位，最高位为1表示后面还有 */
            (uint8_t)(remain_length / 128)              /* 第3字节：剩余长度高7位 */
        };
        if (broker->send_callback(broker->mqtt_comm, fixed_header, 3) != 3) {
            return -1;
        }
    } else {
        return -1;
    }

    /* ---------- 2. 可变报头 ---------- */
    /* 可变报头一共10个字节 */
    /* 第1-2字节：协议名称长度，固定为0x00 0x04（高字节在前） */
    /* 第3-6字节：协议名称，固定为"MQTT"四个字母 */
    /* 第7字节：协议级别，MQTT3.1.1固定为4 */
    /* 第8字节：连接标志，每个位含义见下面 */
    /* 第9-10字节：保活时间，单位秒，高字节在前 */
    uint8_t var_header[10] = {
        0x00, 0x04,                     /* 协议名长度 */
        'M', 'Q', 'T', 'T',             /* 协议名 "MQTT" */
        0x04                            /* 协议级别 */
    };

    /* 连接标志字节（第8字节）：
     * bit7: 用户名标志，1表示有效载荷包含用户名
     * bit6: 密码标志，1表示有效载荷包含密码
     * bit5: 遗嘱保留，1表示遗嘱消息为保留消息
     * bit4-3: 遗嘱QoS，取值0/1/2
     * bit2: 遗嘱标志，1表示有遗嘱消息
     * bit1: 清理会话，1表示清理会话
     * bit0: 保留位，必须为0
     */
    uint8_t flags = 0;
    if (broker->clean_session)   flags |= 0x02;   /* 清理会话 */
    if (broker->will_flag)       flags |= 0x04;   /* 遗嘱标志 */
    flags |= ((broker->will_qos & 0x03) << 3);    /* 遗嘱QoS */
    if (broker->will_retain)     flags |= 0x20;   /* 遗嘱保留 */
    if (password_len)            flags |= 0x40;   /* 密码标志 */
    if (username_len)            flags |= 0x80;   /* 用户名标志 */

    var_header[7] = flags;                           /* 连接标志字节 */
    var_header[8] = (broker->keep_alive >> 8) & 0xFF; /* 保活时间高字节 */
    var_header[9] = broker->keep_alive & 0xFF;        /* 保活时间低字节 */

    if (broker->send_callback(broker->mqtt_comm, var_header, 10) != 10) {
        return -1;
    }

    /* ---------- 3. 有效载荷 ---------- */
    /* 有效载荷按顺序依次为：客户端ID、遗嘱主题（略）、遗嘱消息（略）、用户名、密码 */
    /* 每个字符串都是2字节长度+内容的形式，长度字段高字节在前 */

    /* 客户端标识符 */
    uint8_t len_buf[2] = {
        (client_id_len >> 8) & 0xFF,   /* 长度高字节 */
        client_id_len & 0xFF           /* 长度低字节 */
    };
    if (broker->send_callback(broker->mqtt_comm, len_buf, 2) != 2) {
        return -1;
    }
    if (broker->send_callback(broker->mqtt_comm, broker->client_id, client_id_len) != client_id_len) {
        return -1;
    }

    /* 用户名 */
    if (username_len) {
        len_buf[0] = (username_len >> 8) & 0xFF;
        len_buf[1] = username_len & 0xFF;
        if (broker->send_callback(broker->mqtt_comm, len_buf, 2) != 2) {
            return -1;
        }
        if (broker->send_callback(broker->mqtt_comm, broker->username, username_len) != username_len) {
            return -1;
        }
    }

    /* 密码 */
    if (password_len) {
        len_buf[0] = (password_len >> 8) & 0xFF;
        len_buf[1] = password_len & 0xFF;
        if (broker->send_callback(broker->mqtt_comm, len_buf, 2) != 2) {
            return -1;
        }
        if (broker->send_callback(broker->mqtt_comm, broker->password, password_len) != password_len) {
            return -1;
        }
    }

    return 1;
}

/* 断开连接 */
int8_t mqtt_disconnect(mqtt_broker_handle_t* broker) {
    if ((broker == NULL) || (broker->send_callback == NULL) || (broker->mqtt_comm == (SOCKET)NULL)) {
        return -2;
    }

    /* DISCONNECT报文固定报头只有2字节 */
    /* 第1字节：高4位类型（14），低4位保留为0 */
    /* 第2字节：剩余长度，固定为0 */
    uint8_t fixed_header[2] = {
        (14 << 4),  /* 类型14，保留位0 */
        0x00        /* 剩余长度0 */
    };

    if (broker->send_callback(broker->mqtt_comm, fixed_header, 2) != 2) {
        return -1;
    }

    return 1;
}

/* 发送 PINGREQ */
int8_t mqtt_pingreq(mqtt_broker_handle_t* broker) {
    if ((broker == NULL) || (broker->send_callback == NULL) || (broker->mqtt_comm == (SOCKET)NULL)) {
        return -2;
    }

    /* PINGREQ报文固定报头只有2字节 */
    /* 第1字节：高4位类型（12），低4位保留为0 */
    /* 第2字节：剩余长度，固定为0 */
    uint8_t fixed_header[2] = {
        (12 << 4),  /* 类型12，保留位0 */
        0x00
    };

    if (broker->send_callback(broker->mqtt_comm, fixed_header, 2) != 2) {
        return -1;
    }

    return 1;
}

/* 发送 PINGRESP */
int8_t mqtt_pingresp(mqtt_broker_handle_t* broker) {
    if ((broker == NULL) || (broker->send_callback == NULL) || (broker->mqtt_comm == (SOCKET)NULL)) {
        return -2;
    }

    /* PINGRESP报文固定报头只有2字节 */
    /* 第1字节：高4位类型（13），低4位保留为0 */
    /* 第2字节：剩余长度，固定为0 */
    uint8_t fixed_header[2] = {
        (13 << 4),  /* 类型13，保留位0 */
        0x00
    };

    if (broker->send_callback(broker->mqtt_comm, fixed_header, 2) != 2) {
        return -1;
    }

    return 1;
}

/* 发布消息（自动生成报文标识符） */
int8_t mqtt_publish(mqtt_broker_handle_t* broker,
                    const char* topic, const char* topic_end,
                    const char* msg, const char* msg_end,
                    BOOL dup, BOOL retain, uint8_t qos,
                    uint16_t* msg_id_out) {
    if (msg_id_out) {
        *msg_id_out = broker->seq;
    }
    return mqtt_publish_with_messageid(broker, topic, topic_end, msg, msg_end,
                                       dup, retain, qos, broker->seq++);
}

/* 发布消息（指定报文标识符） */
int8_t mqtt_publish_with_messageid(mqtt_broker_handle_t* broker,
                                   const char* topic, const char* topic_end,
                                   const char* msg, const char* msg_end,
                                   BOOL dup, BOOL retain, uint8_t qos,
                                   uint16_t msg_id) {
    if ((broker == NULL) || (broker->send_callback == NULL) || (broker->mqtt_comm == (SOCKET)NULL)) {
        return -2;
    }
    if ((topic == NULL) || (msg == NULL)) {
        return -2;
    }

    const uint32_t topic_len = topic_end - topic;
    const uint32_t msg_len = msg_end - msg;

    if ((topic_len > 65535) || (msg_len > 65535)) {
        return -2;
    }
    if (qos > 3) {
        return -2;
    }

    uint32_t remain_length = 2 + topic_len + msg_len; /* 主题长度字段2字节 + 主题 + 消息内容 */
    if (qos > 0) {
        remain_length += 2; /* QoS1/2时还需要2字节的报文标识符 */
    }

    /* ---------- 1. 固定报头 ---------- */
    /* 第1字节：高4位报文类型（PUBLISH=3），低4位分别是：
     * bit3: DUP重发标志
     * bit2-1: QoS等级
     * bit0: RETAIN保留标志
     */
    uint8_t byte1 = (3 << 4);           /* 类型3 */
    if (retain) byte1 |= 0x01;          /* RETAIN */
    if (qos & 1) byte1 |= 0x02;         /* QoS bit0 */
    if (qos & 2) byte1 |= 0x04;         /* QoS bit1 */
    if (dup)    byte1 |= 0x08;          /* DUP */

    if (remain_length <= 127) {
        uint8_t fixed_header[2] = {
            byte1,
            (uint8_t)(remain_length & 0x7F)   /* 第2字节：剩余长度，最高位为0 */
        };
        if (broker->send_callback(broker->mqtt_comm, fixed_header, 2) != 2) {
            return -1;
        }
    } else if (remain_length <= 16383) {
        uint8_t fixed_header[3] = {
            byte1,
            (uint8_t)((remain_length % 128) | 0x80),   /* 第2字节：低7位，最高位为1 */
            (uint8_t)(remain_length / 128)             /* 第3字节：高7位 */
        };
        if (broker->send_callback(broker->mqtt_comm, fixed_header, 3) != 3) {
            return -1;
        }
    } else {
        return -2;
    }

    /* ---------- 2. 可变报头 ---------- */
    /* 先发主题长度（2字节，高字节在前），再发主题名（UTF-8字符串） */
    uint8_t topic_len_buf[2] = {
        (topic_len >> 8) & 0xFF,
        topic_len & 0xFF
    };
    if (broker->send_callback(broker->mqtt_comm, topic_len_buf, 2) != 2) {
        return -1;
    }
    if (broker->send_callback(broker->mqtt_comm, topic, topic_len) != topic_len) {
        return -1;
    }

    /* 如果QoS>0，还要发送2字节的报文标识符（高字节在前） */
    if (qos > 0) {
        uint8_t msg_id_buf[2] = {
            (msg_id >> 8) & 0xFF,
            msg_id & 0xFF
        };
        if (broker->send_callback(broker->mqtt_comm, msg_id_buf, 2) != 2) {
            return -1;
        }
    }

    /* ---------- 3. 有效载荷：消息内容 ---------- */
    if (msg_len > 0) {
        if (broker->send_callback(broker->mqtt_comm, msg, msg_len) != msg_len) {
            return -1;
        }
    }

    return 1;
}

/* 发送 PUBACK / PUBREC / PUBREL / PUBCOMP */
int8_t mqtt_pub_ack(mqtt_broker_handle_t* broker, uint16_t msg_id, MQTT_ACK_TYPE type) {
    if ((broker == NULL) || (broker->send_callback == NULL) || (broker->mqtt_comm == (SOCKET)NULL)) {
        return -2;
    }

    /* 固定报头2字节 */
    /* 第1字节：高4位报文类型（由参数type决定），低4位固定为0x02（bit1必须为1，其余保留为0） */
    /* 第2字节：剩余长度，固定为2（因为可变报头只有2字节的报文标识符） */
    uint8_t fixed_header[2] = {
        (uint8_t)((type << 4) | 0x02),  /* 类型 + 固定低4位 */
        0x02                            /* 剩余长度 = 2 */
    };

    if (broker->send_callback(broker->mqtt_comm, fixed_header, 2) != 2) {
        return -1;
    }

    /* 可变报头只有2字节的报文标识符（高字节在前） */
    uint8_t var_header[2] = {
        (msg_id >> 8) & 0xFF,
        msg_id & 0xFF
    };

    if (broker->send_callback(broker->mqtt_comm, var_header, 2) != 2) {
        return -1;
    }

    return 1;
}

/* 订阅主题 */
int8_t mqtt_subscribe(mqtt_broker_handle_t* broker, const char* topic, uint8_t qos_max, uint16_t* msg_id_out) {
    if ((broker == NULL) || (broker->send_callback == NULL) || (broker->mqtt_comm == (SOCKET)NULL)) {
        return -2;
    }
    if (topic == NULL) {
        return -2;
    }

    const uint32_t topic_len = strlen(topic);
    if (topic_len > 65535) {
        return -2;
    }

    const uint32_t remain_length = 2 + 2 + topic_len + 1; /* 报文标识符(2) + 主题长度(2) + 主题 + QoS(1) */
    if (remain_length > 127) {
        return -2; /* 本实现仅支持剩余长度<128的订阅报文，保证固定报头只占2字节 */
    }

    /* 固定报头 */
    /* 第1字节：高4位类型（8），低4位固定为0x02（bit1必须为1，其余保留为0） */
    /* 第2字节：剩余长度 */
    uint8_t fixed_header[2] = {
        (8 << 4) | 0x02,                /* 类型8，低4位固定0x02 */
        (uint8_t)(remain_length & 0x7F)
    };
    if (broker->send_callback(broker->mqtt_comm, fixed_header, 2) != 2) {
        return -1;
    }

    /* 可变报头：2字节报文标识符（高字节在前） */
    uint16_t msg_id = broker->seq++;
    if (msg_id_out) {
        *msg_id_out = msg_id;
    }
    uint8_t var_header[2] = {
        (msg_id >> 8) & 0xFF,
        msg_id & 0xFF
    };
    if (broker->send_callback(broker->mqtt_comm, var_header, 2) != 2) {
        return -1;
    }

    /* 有效载荷：主题长度(2字节) + 主题名 + 期望的QoS(1字节) */
    uint8_t topic_len_buf[2] = {
        (topic_len >> 8) & 0xFF,
        topic_len & 0xFF
    };
    if (broker->send_callback(broker->mqtt_comm, topic_len_buf, 2) != 2) {
        return -1;
    }
    if (broker->send_callback(broker->mqtt_comm, topic, topic_len) != topic_len) {
        return -1;
    }

    uint8_t qos_byte = qos_max & 0x03;   /* 只取低2位有效 */
    if (broker->send_callback(broker->mqtt_comm, &qos_byte, 1) != 1) {
        return -1;
    }

    return 1;
}

/* 取消订阅主题 */
int8_t mqtt_unsubscribe(mqtt_broker_handle_t* broker, const char* topic, uint16_t* msg_id_out) {
    if ((broker == NULL) || (broker->send_callback == NULL) || (broker->mqtt_comm == (SOCKET)NULL)) {
        return -2;
    }
    if (topic == NULL) {
        return -2;
    }

    const uint16_t topic_len = strlen(topic);
    if (topic_len > 65535) {
        return -2;
    }

    const uint32_t remain_length = 2 + 2 + topic_len; /* 报文标识符(2) + 主题长度(2) + 主题 */
    if (remain_length > 127) {
        return -2;
    }

    /* 固定报头 */
    /* 第1字节：高4位类型（10），低4位固定为0x02（bit1必须为1，其余保留为0） */
    /* 第2字节：剩余长度 */
    uint8_t fixed_header[2] = {
        (10 << 4) | 0x02,               /* 类型10，低4位固定0x02 */
        (uint8_t)(remain_length & 0x7F)
    };
    if (broker->send_callback(broker->mqtt_comm, fixed_header, 2) != 2) {
        return -1;
    }

    /* 可变报头：2字节报文标识符（高字节在前） */
    uint16_t msg_id = broker->seq++;
    if (msg_id_out) {
        *msg_id_out = msg_id;
    }
    uint8_t var_header[2] = {
        (msg_id >> 8) & 0xFF,
        msg_id & 0xFF
    };
    if (broker->send_callback(broker->mqtt_comm, var_header, 2) != 2) {
        return -1;
    }

    /* 有效载荷：主题长度(2字节) + 主题名 */
    uint8_t topic_len_buf[2] = {
        (topic_len >> 8) & 0xFF,
        topic_len & 0xFF
    };
    if (broker->send_callback(broker->mqtt_comm, topic_len_buf, 2) != 2) {
        return -1;
    }
    if (broker->send_callback(broker->mqtt_comm, topic, topic_len) != topic_len) {
        return -1;
    }

    return 1;
}

/******************************** FILE END ********************************/