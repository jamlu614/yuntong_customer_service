#include <iostream>
#include <mosquitto.h>
#include <curl/curl.h>
#include <mutex>
#include <cstring>
#include <condition_variable>
#include <app_audio_play.pb.h>
#include <string>
#include <random>
#include <unistd.h>
#include <nlohmann/json.hpp>
#include <fstream>

#include <websocketpp/config/asio_client.hpp>
#include <websocketpp/client.hpp>
#include <uuid/uuid.h>
#include <boost/asio/ssl/context.hpp>
#include <websocketpp/transport/asio/security/tls.hpp>
#include <ini.h>
#include <libgen.h>
#include <string>

typedef websocketpp::client<websocketpp::config::asio_tls_client> client;

using namespace std;
using json = nlohmann::json;

struct mosquitto *mosq;
mutex mtx;
condition_variable cv;
bool enable = true;
bool exitFlag = false;
security::AudioPlayControl audio_cmd;
CURL *curl;
string readBuffer;
string device_id = "001";
string station_id = "0408";
string version_id = "1";
string endpoint = "wss://openspeech.bytedance.com/api/v1/tts/ws_binary";
string appid = "4331214271";
string access_token = "j2ncoUOAg7y9E91LWgBnJqc-bNJfuWi4";
string voice_type = "BV002_streaming";
string cluster = "volcano_tts";
// 定义 Conda 环境名称和 Python 脚本路径
std::string conda_env = "tts-online";                                                       // 替换为你的 Conda 环境名
std::string python_script = "/user_space/rtcpush/tts_online/examples/volcengine/binary.py"; // 替换为你的脚本路径
// int tts_online = 0;

void init_mqtt();
void message_callback(struct mosquitto *mosq, void *obj, const struct mosquitto_message *msg);
void connect_callback(struct mosquitto *mosq, void *obj, int result);
static void playMusic(int cmd);
void publishMessage(mosquitto *mosq, const char *message, const char *topic);
void publishMusicMessage(mosquitto *mosq, const void *message, int len, const char *topic);
size_t WriteCallback(void *contents, size_t size, size_t nmemb, std::string *userp);
string generateRandomString(size_t length);
void request_question(string question);
std::string generate_uuid();
// class TTSWebSocketClient
// {
// public:
//     TTSWebSocketClient()
//     {
//         // 初始化 WebSocket 客户端
//         m_client.init_asio();
//         m_client.clear_access_channels(websocketpp::log::alevel::all);
//         m_client.clear_error_channels(websocketpp::log::elevel::all);

//         m_client.set_tls_init_handler([this](std::weak_ptr<void> conn_weak_ptr)
//                                       {
//             // 创建 TLS 上下文
//             auto ctx = std::make_shared<boost::asio::ssl::context>(boost::asio::ssl::context::tlsv12);

//             // 可选：加载系统默认证书或自定义证书
//             ctx->set_default_verify_paths(); // 系统证书
//             // ctx->load_verify_file("/path/to/ca.pem"); // 自定义证书

//             // 设置证书验证模式
//             ctx->set_verify_mode(boost::asio::ssl::verify_peer);

//             return ctx; });

//         m_client.set_open_handler([this](websocketpp::connection_hdl hdl)
//                                   {
//             std::cout << "Connected!" << std::endl;
//             m_connection_hdl = hdl; });
//         m_client.set_close_handler([this](websocketpp::connection_hdl hdl)
//                                    {
//             std::cout << "Disconnected!" << std::endl;
//             try {
//                 client::connection_ptr con = m_client.get_con_from_hdl(hdl);
//                 const auto& logid = con->get_response_header("X-Tt-Logid");
//                 std::cout<<"logid:"<<logid<<std::endl;
//                 // 获取关闭状态码和原因
//                 websocketpp::close::status::value code = con->get_remote_close_code();

//                 std::string reason = con->get_remote_close_reason();
//                 std::cout << "Disconnected by server! Code: " << code
//                           << ", Reason: " << reason << std::endl;
//             } catch (const websocketpp::exception& e) {
//                 std::cerr << "Error in close_handler: " << e.what() << std::endl;
//             }
//             m_connection_hdl.reset(); });
//         m_client.set_fail_handler([this](websocketpp::connection_hdl hdl)
//                                   {
//             auto con = m_client.get_con_from_hdl(hdl);
//             std::cerr << "Connection Failed: " << con->get_ec().message() << std::endl;
//             m_connection_hdl.reset(); });
//     }

//     // 连接到 WebSocket 服务器
//     void connect(const std::string &uri, const std::string &access_token)
//     {
//         std::cout << "uri:" << uri << std::endl;
//         std::cout << "access_token:" << access_token << std::endl;
//         websocketpp::lib::error_code ec;
//         client::connection_ptr con = m_client.get_connection(uri, ec);
//         if (ec)
//         {
//             std::cerr << "Error Code: " << ec.value() << ", Message: " << ec.message() << std::endl;
//             throw std::runtime_error("Connection error: " + ec.message());
//         }

//         // 设置请求头
//         con->append_header("Authorization", "Bearer;" + access_token);

//         // 设置消息处理器
//         m_client.set_message_handler([this](websocketpp::connection_hdl hdl, client::message_ptr msg)
//                                      { this->on_message(hdl, msg); });

//         // 发起连接
//         m_client.connect(con);
//     }

//     // 发送 TTS 请求
//     void send_tts_request(const std::string &appid, const std::string &voice_type, const std::string &text)
//     {

//         try
//         {
//             // 构造 JSON 请求
//             json request = {
//                 {"app", {
//                             {"appid", appid}, {"cluster", "volcano_tts"} // 根据实际情况调整
//                         }},
//                 {"user", {{"uid", generate_uuid()}}},
//                 {"audio", {{"voice_type", voice_type}, {"encoding", "pcm"}}},
//                 {"request", {{"reqid", generate_uuid()}, {"text", text}, {"operation", "submit"}, {"with_timestamp", "1"}, {"extra_param", json{{"disable_markdown_filter", false}}.dump()}}}};
//             // 发送请求 request.dump()
//             m_client.send(m_connection_hdl, request.dump(), websocketpp::frame::opcode::text);
//         }
//         catch (const websocketpp::exception &e)
//         {
//             std::cerr << "Send Error: " << e.what() << std::endl;
//         }
//     }

//     // 运行客户端（启动 Asio 事件循环）
//     void run()
//     {
//         m_client.run();
//     }

//     // 消息处理函数
//     void on_message(websocketpp::connection_hdl hdl, client::message_ptr msg)
//     {
//         if (msg->get_opcode() == websocketpp::frame::opcode::binary)
//         {
//             // 处理二进制音频数据
//             const auto &payload = msg->get_payload();
//             m_audio_data.insert(m_audio_data.end(), payload.begin(), payload.end());
//         }
//         else if (msg->get_opcode() == websocketpp::frame::opcode::text)
//         {
//             // 处理文本消息（如服务器响应）
//             std::cout << "Received text message: " << msg->get_payload() << std::endl;
//         }
//         std::cout << "Received text message: " << msg->get_payload() << std::endl;
//     }

//     // 保存音频数据到文件
//     void save_audio_to_file(const std::string &filename)
//     {
//         std::ofstream out_file(filename, std::ios::binary);
//         out_file.write(reinterpret_cast<const char *>(m_audio_data.data()), m_audio_data.size());
//         out_file.close();
//         std::cout << "Audio saved to " << filename << " (" << m_audio_data.size() << " bytes)" << std::endl;
//     }

// private:
//     client m_client;
//     websocketpp::connection_hdl m_connection_hdl;
//     std::vector<uint8_t> m_audio_data;
// };

static void Handler(int sig)
{

    publishMessage(mosq, "3", "tts-online/flag");

    // usleep(1000*1000);
    exitFlag = true;

    fprintf(stderr, "\nCaught Ctrl + C. Exiting...\n");
}

// 生成 UUID
std::string generate_uuid()
{
    uuid_t uuid;
    uuid_generate_random(uuid);
    char str[37];
    uuid_generate(uuid);
    uuid_unparse(uuid, str);
    return std::string(str);
}

// 获取集群名称（类似 Python 的 get_cluster）
std::string get_cluster(const std::string &voice_type)
{
    if (voice_type.rfind("S_", 0) == 0)
    { // 检查是否以 "S_" 开头
        return "volcano_icl";
    }
    return "volcano_tts";
}

// 创建并运行客户端
// TTSWebSocketClient t_client;
// void init_wss()
// {
//     // 运行客户端（阻塞，直到连接关闭）
//     // t_client.run();
//     try
//     {
//         t_client.connect(endpoint, access_token);
//     }
//     catch (const std::exception &e)
//     {
//         std::cerr << "Exception: " << e.what() << std::endl;
//     }
//     std::thread ws_thread([]()
//                           { t_client.run(); });

//     ws_thread.join();

//     // 保存音频数据到文件
//     t_client.save_audio_to_file("output.wav");
// }

void init_tts_online()
{
    std::string command = "conda run -n " + conda_env + " python " + python_script;
    // 通过 bash 执行（因为 conda activate 需要交互式 shell）
    std::string full_command = "bash -c \"" + command + "\"";

    int ret = system(full_command.c_str());
    // if (ret != 0)
    // {
    //     // 错误处理
    //     cout << "执行命令失败" << endl;
    // }
}

static int handler_INI(void *user, const char *section, const char *name,
                       const char *value)
{
#define MATCH(s, n) strcmp(section, s) == 0 && strcmp(name, n) == 0
    if (MATCH("user", "version"))
    {
        version_id = atoi(value);
    }
    else if (MATCH("user", "device_id"))
    {
        device_id = atoi(value);
    }
    else if (MATCH("user", "station_id"))
    {
        station_id = atoi(value);
    }
    else
    {
        return 0; /* unknown section/name, error */
    }
    return 1;
}

std::string get_executable_path()
{
    char buf[PATH_MAX];
    ssize_t len = readlink("/proc/self/exe", buf, sizeof(buf) - 1);
    if (len != -1)
    {
        buf[len] = '\0';
        return std::string(buf);
    }
    else
    {
        perror("readlink");
        return "";
    }
}

std::string get_executable_directory()
{
    std::string path = get_executable_path();
    if (!path.empty())
    {
        char dir[PATH_MAX];
        // 使用 dirname
        char *result = dirname(dir); // 注意：dirname 会修改 dir 的内容
        if (result != NULL)
        {
            return std::string(result);
        }
    }
    return "";
}

int main(int, char **)
{
    signal(SIGQUIT, Handler);
    signal(SIGABRT, Handler);
    signal(SIGINT, Handler);

        std::string config_path(get_executable_directory() + "/config.ini");
    std::string config_path2(get_executable_directory() + "/../config.ini");
    if (ini_parse(config_path.c_str(), handler_INI, NULL) < 0)
    {
        if (ini_parse(config_path2.c_str(), handler_INI,NULL) < 0)
        {
            printf("Can't load 'config.ini'\n");
            return 1;
        }
    }

    init_mqtt();
    // init_tts_online();
    // init_wss();

    while (!exitFlag)
    {
        usleep(100 * 1000);
    }
    mosquitto_loop_stop(mosq, true);
    mosquitto_destroy(mosq);
    mosquitto_lib_cleanup();
}
// void ttsOnline(string text)
// {
//     std::cout << "tts 合成语音" << std::endl;
//     t_client.send_tts_request(appid, voice_type, text);
// }

// 解码 UTF-8 字符（返回 Unicode 码点）
bool decode_utf8(const std::string &text, size_t &i, uint32_t &codepoint)
{
    if (i >= text.size())
        return false;

    uint8_t c = text[i];
    if ((c & 0x80) == 0x00)
    { // 1-byte (ASCII)
        codepoint = c;
        i += 1;
    }
    else if ((c & 0xE0) == 0xC0)
    { // 2-byte
        if (i + 1 >= text.size())
            return false;
        codepoint = (c & 0x1F) << 6 | (text[i + 1] & 0x3F);
        i += 2;
    }
    else if ((c & 0xF0) == 0xE0)
    { // 3-byte (中文常用)
        if (i + 2 >= text.size())
            return false;
        codepoint = (c & 0x0F) << 12 | (text[i + 1] & 0x3F) << 6 | (text[i + 2] & 0x3F);
        i += 3;
    }
    else if ((c & 0xF8) == 0xF0)
    { // 4-byte (生僻字)
        if (i + 3 >= text.size())
            return false;
        codepoint = (c & 0x07) << 18 | (text[i + 1] & 0x3F) << 12 | (text[i + 2] & 0x3F) << 6 | (text[i + 3] & 0x3F);
        i += 4;
    }
    else
    {
        return false; // 无效 UTF-8
    }
    return true;
}

// **最终正确的分割函数**
std::vector<std::string> split_utf8(const std::string &text)
{
    std::vector<std::string> parts;
    size_t start = 0; // 记录单词的起始位置

    for (size_t i = 0; i < text.size();)
    {
        uint32_t codepoint;
        if (!decode_utf8(text, i, codepoint))
            break;

        // 如果是中文标点符号（如 ，。！？），则分割
        if (codepoint == 0x3002 || // 。 (中文句号)
            codepoint == 0xFF0C || // ， (中文逗号)
            codepoint == 0xFF01 || // ！ (中文感叹号)
            codepoint == 0xFF1F)
        { // ？ (中文问号)
            // 如果当前已经有单词，则添加到结果中
            if (i > start)
            {
                parts.push_back(text.substr(start, i - start));
            }
            // 跳过标点符号，并重置 start 到下一个位置
            start = i; // 标点符号后的位置作为新起点
        }
    }

    // 处理最后一个单词
    if (start < text.size())
    {
        parts.push_back(text.substr(start));
    }

    return parts;
}

void request_question(string question)
{
    CURLcode ret;
    curl = curl_easy_init();
    if (curl)
    {
        string url = "https://aimetro.grgbanking.com/test/guangzhou/device/question-query/";
        curl_easy_setopt(curl, CURLOPT_URL, url.c_str());
        curl_easy_setopt(curl, CURLOPT_POST, 1L);
        struct curl_slist *headers = NULL;
        headers = curl_slist_append(headers, "Content-Type: application/json"); // 设置头部信息
        curl_easy_setopt(curl, CURLOPT_HTTPHEADER, headers);                    // 应用头部信息
        std::string session_id = generateRandomString(16);
        std::string request_id = generateRandomString(16);
        std::string postData =
            "{\"device_id\":\"" + device_id + "\"," +
            "\"station_id\":\"" + station_id + "\"," +
            "\"question\":\"" + question + "\"," +
            "\"session_id\":\"" + session_id + "\"," +
            "\"request_id\":\"" + request_id + "\"," +
            R"(
            "last_history_id":0,
            "user_id":"",
            "source":1,
            "history_id":0,
            "language_type":0
            })";
        // cout << postData << endl;
        curl_easy_setopt(curl, CURLOPT_POSTFIELDS, postData.c_str());     // 设置POST字段数据
        curl_easy_setopt(curl, CURLOPT_POSTFIELDSIZE, postData.length()); // 使用字符串的实际长度
        // 设置回调函数，用于接收返回的数据
        curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION, WriteCallback);
        curl_easy_setopt(curl, CURLOPT_WRITEDATA, &readBuffer); // 将返回的数据传递给readBuffer
        ret = curl_easy_perform(curl);
        if (ret != CURLE_OK)
        {
            fprintf(stderr, "curl_easy_perform() failed: %s\n", curl_easy_strerror(ret));
        }
        else
        {
            // std::cout << "Response: " << readBuffer << std::endl; // 输出返回的数据
            json obj = json::parse(readBuffer);
            int error_code = obj["error_code"];
            if (error_code == 200)
            {
                cout << "answer: " << obj["data"]["answers"]["answer"] << endl;
                auto str = string(obj["data"]["answers"]["answer"]);
                // if (tts_online)
                // {
                //     publishMessage(mosq, str.c_str(), "tts-online/msg");
                //     std::cout << "发送tts消息" << std::endl;
                // }

                publishMessage(mosq, str.c_str(), "tts-online/msg");
                std::vector<std::string> answer_set = split_utf8(str.c_str());
                for (const auto &token : answer_set)
                {
                    publishMessage(mosq, token.c_str(), "ai/tts");
                    cout << "answer_set:" << token << endl;
                }
                std::cout << "发送tts消息" << std::endl;
            }
            else
            {
                cout << obj["error_msg"] << endl;
            }
        }
        readBuffer = "";
        curl_slist_free_all(headers); // 释放头部信息列表内存
        curl_easy_cleanup(curl);      // 清理CURL会话资源
    }
}

string generateRandomString(size_t length)
{
    const std::string chars =
        "0123456789"
        "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
        "abcdefghijklmnopqrstuvwxyz";

    std::random_device rd;
    std::mt19937 gen(rd());
    std::uniform_int_distribution<> dis(0, chars.size() - 1);

    std::string result;
    result.reserve(length);

    for (size_t i = 0; i < length; ++i)
    {
        result += chars[dis(gen)];
    }

    return result;
}

size_t WriteCallback(void *contents, size_t size, size_t nmemb, std::string *userp)
{
    size_t totalSize = size * nmemb;
    userp->append((char *)contents, totalSize);
    return totalSize;
}

void init_mqtt()
{
    mosquitto_lib_init();
    mosq = mosquitto_new("server", true, nullptr);
    mosquitto_connect_callback_set(mosq, connect_callback);
    mosquitto_message_callback_set(mosq, message_callback);

    if (mosquitto_connect(mosq, "localhost", 1883, 60) != MOSQ_ERR_SUCCESS)
    {
        std::cerr << "Failed to connect!" << std::endl;
        return;
    }
    mosquitto_loop_start(mosq);
}

void message_callback(struct mosquitto *mosq, void *obj, const struct mosquitto_message *msg)
{
    std::cout << "Received: " << msg->topic << " -> " << (char *)msg->payload << std::endl;
    if (strcmp(msg->topic, "customer/enable") == 0)
    {
        // std::cout << "Received: " << msg->topic << " -> " << (char *)msg->payload << std::endl;
        // 1、2 离线语音 3、关闭ai播放 4、开启ai对话
        if (strcmp((char *)msg->payload, "1") == 0 || strcmp((char *)msg->payload, "2") == 0)
        {
            publishMessage(mosq, "1", "alsa/enable");
        }
        else if (strcmp((char *)msg->payload, "3") == 0)
        {
            enable = false;
        }
        else if (strcmp((char *)msg->payload, "4") == 0)
        {
            enable = true;
        }
    }

    if (strcmp(msg->topic, "customer/message") == 0)
    {
        if (enable)
        {
            std::cout << "question: " << (char *)msg->payload << std::endl;
            char *message = (char *)msg->payload;
            request_question(string(message));
        }
    }

    // if (strcmp(msg->topic, "tts-online/flag") == 0)
    // {
    //     if (strcmp((char *)msg->payload, "1") == 0)
    //     {
    //         tts_online = 1;
    //     }
    // }
}

void connect_callback(struct mosquitto *mosq, void *obj, int result)
{
    if (!result)
    {
        mosquitto_subscribe(mosq, NULL, "customer/enable", 1);
        mosquitto_subscribe(mosq, NULL, "customer/message", 1);
        mosquitto_subscribe(mosq, NULL, "tts-online/flag", 1);
    }
}

static void playMusic(int cmd)
{
    audio_cmd.set_alsa_speech(cmd);
    int len = audio_cmd.ByteSize();
    char buf[len];
    audio_cmd.SerializeToArray(buf, len);
    publishMusicMessage(mosq, buf, len, "audio/play");
}

void publishMessage(mosquitto *mosq, const char *message, const char *topic)
{
    int qos = 1;         // 服务质量等级（0, 1, 或 2）
    bool retain = false; // 是否保留消息
    // 发布启动失败消息publishMessage
    int ret = mosquitto_publish(mosq, nullptr, topic, strlen(message), message, qos, retain);
    if (ret != MOSQ_ERR_SUCCESS)
    {
        std::cerr << "Error: Failed to publish message." << std::endl;
    }
    else
    {
        std::cout << "enable alsa published successfully." << std::endl;
    }
}

void publishMusicMessage(mosquitto *mosq, const void *message, int len, const char *topic)
{
    int qos = 1;         // 服务质量等级（0, 1, 或 2）
    bool retain = false; // 是否保留消息
    int ret = mosquitto_publish(mosq, nullptr, topic, len, message, qos, retain);
    if (ret != MOSQ_ERR_SUCCESS)
    {
        std::cerr << "Error: Failed to publish message." << std::endl;
    }
    else
    {
        security::AudioPlayControl msg;
        msg.ParseFromArray(message, len);
        std::cout << "publish topic:" << topic << " msg:" << msg.alsa_speech() << std::endl;
    }
}
