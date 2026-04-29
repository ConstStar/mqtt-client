#ifndef _MQTT_H_
#define _MQTT_H_

#ifdef __cplusplus
extern "C" {
#endif

#include <stdint.h>
#include <assert.h>

/* 平台兼容类型定义 */
#ifdef _WIN32
    #include <winsock2.h>
    typedef SOCKET socket_t;
#else
    typedef int socket_t;
    #define SOCKET socket_t
    #define INVALID_SOCKET (-1)
#endif

#ifndef BOOL
    typedef int BOOL;
    #define TRUE  1
    #define FALSE 0
#endif

#ifdef _MQTT_C_
#define EXT
#else
#define EXT extern
#endif

/***************************************************************************
                            可配置宏定义
***************************************************************************/
#ifndef MQTT_CONF_USERNAME_LENGTH
    #define MQTT_CONF_USERNAME_LENGTH 16      /* 用户名最大长度 */
#endif

#ifndef MQTT_CONF_PASSWORD_LENGTH
    #define MQTT_CONF_PASSWORD_LENGTH 66      /* 密码最大长度 */
#endif

/* MQTT 报文类型（高4位） */
#define MQTT_MSG_CONNECT       1<<4
#define MQTT_MSG_CONNACK       2<<4
#define MQTT_MSG_PUBLISH       3<<4
#define MQTT_MSG_PUBACK        4<<4
#define MQTT_MSG_PUBREC        5<<4
#define MQTT_MSG_PUBREL        6<<4
#define MQTT_MSG_PUBCOMP       7<<4
#define MQTT_MSG_SUBSCRIBE     8<<4
#define MQTT_MSG_SUBACK        9<<4
#define MQTT_MSG_UNSUBSCRIBE  10<<4
#define MQTT_MSG_UNSUBACK     11<<4
#define MQTT_MSG_PINGREQ      12<<4
#define MQTT_MSG_PINGRESP     13<<4
#define MQTT_MSG_DISCONNECT   14<<4

/* 通用响应报文类型 */
typedef enum {
    MQTT_ACK_TYPE_PUBACK = 4,
    MQTT_ACK_TYPE_PUBREC = 5,
    MQTT_ACK_TYPE_PUBREL = 6,
    MQTT_ACK_TYPE_PUBCOMP = 7
} MQTT_ACK_TYPE;

/* MQTT 连接句柄结构体 */
typedef struct {
    SOCKET mqtt_comm;                               /* socket 句柄 */
    int (*send_callback)(SOCKET socket_info, const void* buf, unsigned int count); /* 发送回调函数 */

    /* 连接信息 */
    char client_id[52];                             /* 客户端标识符 */

    /* 认证信息 */
    char username[MQTT_CONF_USERNAME_LENGTH];       /* 用户名 */
    char password[MQTT_CONF_PASSWORD_LENGTH];       /* 密码 */

    /* 遗嘱主题相关 */
    BOOL will_retain;                               /* 遗嘱保留 */
    uint8_t will_qos;                               /* 遗嘱 Qos 0~2 */
    BOOL will_flag;                                 /* 遗嘱标志 */
    BOOL clean_session;                             /* 清理会话 */

    /* 管理字段 */
    uint16_t seq;                                   /* 报文标识符序列号 */
    uint16_t keep_alive;                            /* 保持连接时间（秒） */
} mqtt_broker_handle_t;

/***************************************************************************
                            报文解析宏
***************************************************************************/
/** 提取报文类型 */
#define MQTTParseMessageType(buffer) ( *(buffer) & 0xF0 )

/** 判断是否为重发报文 */
#define MQTTParseMessageDuplicate(buffer) ( *(buffer) & 0x08 )

/** 提取报文 QoS 等级 */
#define MQTTParseMessageQos(buffer) ( (*(buffer) & 0x06) >> 1 )

/** 判断是否为保留报文 */
#define MQTTParseMessageRetain(buffer) ( *(buffer) & 0x01 )

/***************************************************************************
                            对外函数声明
***************************************************************************/

/** 解析剩余长度字段所占用的字节数
 * @param buf 指向报文缓冲区的指针
 * @return 剩余长度字段的字节数 (1~4)
 */
EXT uint8_t mqtt_num_rem_len_bytes(const uint8_t* buf);

/** 解析剩余长度的实际值
 * @param buf 指向报文缓冲区的指针
 * @return 剩余长度值
 */
EXT uint16_t mqtt_parse_rem_len(const uint8_t* buf);

/** 解析报文标识符
 * @param buf 指向报文缓冲区的指针
 * @return 报文标识符（若无则返回0）
 */
EXT uint16_t mqtt_parse_msg_id(const uint8_t* buf);

/** 计算整个 MQTT 报文的总长度
 * @param buf 指向报文缓冲区的指针
 * @return 报文总长度（字节数）
 */
EXT uint16_t mqtt_message_len(const uint8_t* buf);

/** 解析 PUBLISH 报文中的主题
 * @param buf 指向报文缓冲区的指针
 * @param topic 用于存放主题字符串的缓冲区
 * @return 主题长度（字节数），0 表示不是 PUBLISH 报文
 */
EXT uint16_t mqtt_parse_pub_topic(const uint8_t* buf, uint8_t* topic);

/** 获取 PUBLISH 报文主题的指针（内部使用） */
EXT uint16_t mqtt_parse_pub_topic_ptr(const uint8_t* buf, const uint8_t** topic_ptr);

/** 解析 PUBLISH 报文中的消息内容
 * @param buf 指向报文缓冲区的指针
 * @param msg 用于存放消息内容的缓冲区
 * @return 消息长度（字节数），0 表示不是 PUBLISH 报文
 */
EXT uint16_t mqtt_parse_publish_msg(const uint8_t* buf, uint8_t* msg);

/** 获取 PUBLISH 报文消息内容的指针（内部使用） */
EXT uint16_t mqtt_parse_pub_msg_ptr(const uint8_t* buf, const uint8_t** msg_ptr);

/** 初始化 MQTT 连接句柄
 * @param broker 连接句柄指针
 * @param client_id 客户端标识符
 * @param client_id_len 客户端标识符长度
 * @retval  1 成功
 * @retval -2 参数错误
 */
EXT int8_t mqtt_init(mqtt_broker_handle_t* broker, const char* client_id, uint16_t client_id_len);

/** 设置认证信息（用户名和密码）
 * @param broker 连接句柄指针
 * @param username 用户名
 * @param username_len 用户名长度
 * @param password 密码
 * @param password_len 密码长度
 * @retval  1 成功
 * @retval -2 参数错误
 */
EXT int8_t mqtt_init_auth(mqtt_broker_handle_t* broker,
                          const char* username, uint16_t username_len,
                          const char* password, uint16_t password_len);

/** 设置保持连接时间
 * @param broker 连接句柄指针
 * @param alive 保持连接时间（秒）
 */
EXT void mqtt_set_alive(mqtt_broker_handle_t* broker, uint16_t alive);

/** 连接至 MQTT Broker
 * @param broker 连接句柄指针
 * @retval  1 成功
 * @retval -1 发送失败
 * @retval -2 参数错误
 */
EXT int8_t mqtt_connect(mqtt_broker_handle_t* broker);

/** 断开 MQTT 连接
 * @param broker 连接句柄指针
 * @retval  1 成功
 * @retval -1 发送失败
 * @retval -2 参数错误
 */
EXT int8_t mqtt_disconnect(mqtt_broker_handle_t* broker);

/** 发送 PINGREQ 报文
 * @param broker 连接句柄指针
 * @retval  1 成功
 * @retval -1 发送失败
 * @retval -2 参数错误
 */
EXT int8_t mqtt_pingreq(mqtt_broker_handle_t* broker);

/** 发送 PINGRESP 报文
 * @param broker 连接句柄指针
 * @retval  1 成功
 * @retval -1 发送失败
 * @retval -2 参数错误
 */
EXT int8_t mqtt_pingresp(mqtt_broker_handle_t* broker);

/** 发布消息（自动生成报文标识符）
 * @param broker 连接句柄指针
 * @param topic 主题
 * @param topic_len 主题长度
 * @param msg 消息内容
 * @param msg_len 消息长度
 * @param dup DUP 标志
 * @param retain RETAIN 标志
 * @param qos QoS 等级 (0/1/2)
 * @param msg_id_out 输出报文标识符（可为 NULL）
 * @retval  1 成功
 * @retval -1 发送失败
 * @retval -2 参数错误
 */
EXT int8_t mqtt_publish(mqtt_broker_handle_t* broker,
                        const char* topic, uint16_t topic_len,
                        const char* msg, uint16_t msg_len,
                        BOOL dup, BOOL retain, uint8_t qos,
                        uint16_t* msg_id_out);

/** 发布消息（指定报文标识符，用于重发）
 * @param broker 连接句柄指针
 * @param topic 主题
 * @param topic_len 主题长度
 * @param msg 消息内容
 * @param msg_len 消息长度
 * @param dup DUP 标志
 * @param retain RETAIN 标志
 * @param qos QoS 等级 (0/1/2)
 * @param msg_id 指定的报文标识符
 * @retval  1 成功
 * @retval -1 发送失败
 * @retval -2 参数错误
 */
EXT int8_t mqtt_publish_with_messageid(mqtt_broker_handle_t* broker,
                                       const char* topic, uint16_t topic_len,
                                       const char* msg, uint16_t msg_len,
                                       BOOL dup, BOOL retain, uint8_t qos,
                                       uint16_t msg_id);

/** 发送 PUBACK / PUBREC / PUBREL / PUBCOMP 报文
 * @param broker 连接句柄指针
 * @param msg_id 报文标识符
 * @param type 响应类型
 * @retval  1 成功
 * @retval -1 发送失败
 * @retval -2 参数错误
 */
EXT int8_t mqtt_pub_ack(mqtt_broker_handle_t* broker, uint16_t msg_id, MQTT_ACK_TYPE type);

/** 订阅主题
 * @param broker 连接句柄指针
 * @param topic 主题
 * @param topic_len 主题长度
 * @param qos_max 支持的最大 QoS 等级
 * @param msg_id_out 输出报文标识符（可为 NULL）
 * @retval  1 成功
 * @retval -1 发送失败
 * @retval -2 参数错误
 */
EXT int8_t mqtt_subscribe(mqtt_broker_handle_t* broker,
                          const char* topic, uint16_t topic_len,
                          uint8_t qos_max, uint16_t* msg_id_out);

/** 取消订阅主题
 * @param broker 连接句柄指针
 * @param topic 主题
 * @param topic_len 主题长度
 * @param msg_id_out 输出报文标识符（可为 NULL）
 * @retval  1 成功
 * @retval -1 发送失败
 * @retval -2 参数错误
 */
EXT int8_t mqtt_unsubscribe(mqtt_broker_handle_t* broker,
                            const char* topic, uint16_t topic_len,
                            uint16_t* msg_id_out);

#ifdef __cplusplus
}
#endif

#undef EXT
#endif /* _MQTT_H_ */