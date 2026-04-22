# 轻量级 MQTT 客户端库

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

一个使用标准 C 语言编写的 **MQTT 3.1.1** 客户端库，专为资源受限的嵌入式系统及高度定制化应用设计。  
**核心亮点**：网络层解耦、报文构造透明、零动态内存、极高可移植性。

---

## 1. 特性

| 特性 | 说明 |
| :--- | :--- |
| **🚀 轻量级** | 纯 C 实现，无外部依赖，代码体积小。报文构造基于栈上数组，无动态内存分配。 |
| **🔧 易于扩展** | 报文构造逻辑使用位运算和数组填充，不隐藏细节，可轻松修改或增加报文类型。 |
| **🎯 灵活性高** | 网络层通过回调函数解耦，只需提供一个 `send` 函数即可对接任意 TCP/IP 协议栈。 |
| **📦 无结构体位域** | 彻底告别因编译器差异导致的位域错乱、字节序问题。 |
| **🔌 事件驱动友好** | 不内置接收循环，可无缝集成到 `select`、`epoll` 或 RTOS 任务中。 |

---

## 2. 功能亮点与扩展能力

本库完整支持 **MQTT 3.1.1** 协议规范。核心优势在于协议之外的**架构设计**：

- **网络层解耦**  
  库不包含任何 socket 连接代码，只依赖一个 `send_callback` 函数指针。通过替换此回调，无需修改源码即可支持：
  - **SSL/TLS**：对接 mbedTLS、wolfSSL、OpenSSL 等加密库。
  - **非 IP 承载**：例如串口透传、BLE、LoRa 等自定义传输层。

- **报文构造透明**  
  所有报文通过填充栈上字节数组生成，无结构体位域。开发者可随时检查、修改任意字节，便于协议调试和私有扩展。

- **零动态内存**  
  库内部无 `malloc` / `free` 调用，内存占用完全由调用者控制，适合长期运行的嵌入式设备。

- **事件驱动集成**  
  只提供报文构造与解析函数，可轻松融入任何事件循环模型（`select` / `poll` / `epoll` / RTOS 消息队列）。

- **编译期可配置**  
  通过修改 `mqtt.h` 中的宏定义，可裁剪用户名/密码缓冲区大小，进一步减少 RAM 占用。

- **纯净标准 C**  
  仅依赖 `memcpy`、`memset`、`strlen`，无操作系统绑定，移植门槛极低。

---

## 3. 参考规范

本库基于 **MQTT 3.1.1** 协议标准实现，报文格式和字段定义严格遵循官方规范。  
中文版参考文档：[MQTT 3.1.1 中文版 PDF](MQTT-3.1.1-CN.pdf)

---

## 4. 快速开始

### 4.1 文件清单

- `mqtt.h` – 头文件（类型定义、API 声明）
- `mqtt.c` – 源文件（报文构造与解析实现）
- `demo_linux.c` – Linux 平台示例程序（使用 `select` 事件循环）

### 4.2 移植与集成

将 `mqtt.h` 和 `mqtt.c` 添加到工程中，并实现一个**网络发送回调函数**：

```c
// Linux 示例
int socket_send(int sock, const void* buf, unsigned int count) {
    return send(sock, buf, count, MSG_NOSIGNAL);
}
```

### 4.3 基本使用流程

```c
#include "mqtt.h"

mqtt_broker_handle_t broker;

// 1. 初始化
mqtt_init(&broker, "my_client_id", strlen("my_client_id"));
mqtt_set_alive(&broker, 30); // 心跳间隔 30 秒

// 2. 设置网络发送回调与 socket
broker.send_callback = socket_send;
broker.mqtt_comm = your_socket_fd;

// 3. 连接 Broker
mqtt_connect(&broker);

// 4. 订阅主题
mqtt_subscribe(&broker, "test/topic", 1, NULL);

// 5. 发布消息
const char* topic = "test/topic";
const char* payload = "Hello MQTT";
mqtt_publish(&broker,
             topic, topic + strlen(topic),
             payload, payload + strlen(payload),
             FALSE, FALSE, 1, NULL);

// 6. 主循环中接收并解析报文（参考 demo）
// ...

// 7. 断开连接
mqtt_disconnect(&broker);
```

### 4.4 运行 Demo (Linux)

```bash
gcc -o mqtt_demo demo_linux.c mqtt.c -lpthread
./mqtt_demo
```

连接成功后，输入 `test/hello "Hello MQTT"` 即可向公共测试服务器发布消息。

---

## 5. API 参考

### 5.1 初始化和配置

| 函数 | 说明 |
| :--- | :--- |
| `int8_t mqtt_init(mqtt_broker_handle_t* broker, const char* client_id, uint16_t client_id_len)` | 初始化连接句柄，设置客户端 ID。 |
| `int8_t mqtt_init_auth(mqtt_broker_handle_t* broker, const char* username, const char* password)` | 设置用户名和密码（可选）。 |
| `void mqtt_set_alive(mqtt_broker_handle_t* broker, uint16_t alive)` | 设置 Keep Alive 时间（秒）。 |

### 5.2 连接管理

| 函数 | 说明 |
| :--- | :--- |
| `int8_t mqtt_connect(mqtt_broker_handle_t* broker)` | 发送 CONNECT 报文。 |
| `int8_t mqtt_disconnect(mqtt_broker_handle_t* broker)` | 发送 DISCONNECT 报文。 |
| `int8_t mqtt_pingreq(mqtt_broker_handle_t* broker)` | 发送 PINGREQ 报文。 |
| `int8_t mqtt_pingresp(mqtt_broker_handle_t* broker)` | 发送 PINGRESP 报文。 |

### 5.3 发布消息

| 函数 | 说明 |
| :--- | :--- |
| `int8_t mqtt_publish(mqtt_broker_handle_t* broker, const char* topic, const char* topic_end, const char* msg, const char* msg_end, BOOL dup, BOOL retain, uint8_t qos, uint16_t* msg_id_out)` | 发布消息，自动分配报文标识符。 |
| `int8_t mqtt_publish_with_messageid(...)` | 发布消息，指定报文标识符（用于重发）。 |
| `int8_t mqtt_pub_ack(mqtt_broker_handle_t* broker, uint16_t msg_id, MQTT_ACK_TYPE type)` | 发送 PUBACK / PUBREC / PUBREL / PUBCOMP。 |

### 5.4 订阅与取消订阅

| 函数 | 说明 |
| :--- | :--- |
| `int8_t mqtt_subscribe(mqtt_broker_handle_t* broker, const char* topic, uint8_t qos_max, uint16_t* msg_id_out)` | 订阅主题。 |
| `int8_t mqtt_unsubscribe(mqtt_broker_handle_t* broker, const char* topic, uint16_t* msg_id_out)` | 取消订阅主题。 |

### 5.5 报文解析

| 函数 / 宏 | 说明 |
| :--- | :--- |
| `MQTTParseMessageType(buf)` | 获取报文类型（高 4 位）。 |
| `MQTTParseMessageQos(buf)` | 获取 QoS 等级。 |
| `mqtt_parse_rem_len(buf)` | 获取剩余长度值。 |
| `mqtt_parse_msg_id(buf)` | 获取报文标识符。 |
| `mqtt_parse_pub_topic(buf, topic)` | 提取 PUBLISH 报文的主题。 |
| `mqtt_parse_publish_msg(buf, msg)` | 提取 PUBLISH 报文的消息内容。 |
| `mqtt_message_len(buf)` | 计算完整报文的字节数。 |

---

## 6. 扩展指南

### 6.1 添加新的报文类型

1. 在 `mqtt.h` 中定义报文类型宏（例如 `#define MQTT_MSG_AUTH 15<<4`）。
2. 在 `mqtt.c` 中参照现有构造函数编写报文填充逻辑。
3. 在接收处理分支中增加对新类型的解析。

### 6.2 对接其他网络协议栈

提供符合以下原型的发送回调并赋值给 `broker.send_callback` 即可：

```c
int my_send(SOCKET socket, const void* data, unsigned int len);
```

`SOCKET` 类型在不同平台下的定义方式：

- Linux / BSD：`typedef int SOCKET;`
- Windows：包含 `<winsock2.h>` 后自动定义
- 裸机 / lwIP：可定义为 `void*` 或自定义结构指针

---

## 7. 移植说明

本库默认依赖以下类型，若目标平台未提供，请在包含 `mqtt.h` 前定义：

| 类型 | 说明 | 示例定义 |
| :--- | :--- | :--- |
| `SOCKET` | 套接字句柄类型 | `#define SOCKET int` |
| `BOOL` / `TRUE` / `FALSE` | 布尔类型及常量 | 库已自动处理 |
| `int8_t` / `uint8_t` / ... | 标准整型 | 包含 `<stdint.h>` |

对于裸机或 RTOS 环境，需自行提供 `memcpy`、`memset`、`strlen` 等标准库函数。

---