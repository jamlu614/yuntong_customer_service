#!/usr/bin/env python3
import json
import logging
import uuid
import websockets
from protocols import MsgType, full_client_request, receive_message

import subprocess
import paho.mqtt.client as mqtt
import threading
from collections import deque
import time

MQTT_BROKER = "localhost"  # 公共测试服务器（可替换为你的服务器地址）
MQTT_PORT = 1883                   # 默认 MQTT 端口
MQTT_TOPIC = "tts-online/msg"          # 主题
MQTT_TOPIC2 = "tts-online/flag"          # 主题
exitFlag = False
q = deque()

appInfo = {
    "appid" : "4331214271",
    "access_token" : "j2ncoUOAg7y9E91LWgBnJqc-bNJfuWi4",
    "voice_type" : "BV002_streaming",
    "encoding" : "pcm",
    "cluster" : "volcano_tts",
    "endpoint":"wss://openspeech.bytedance.com/api/v1/tts/ws_binary"
}

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# 回调函数：当连接建立时触发
def on_connect(client, userdata, flags, rc):
    print("Connected with result code " + str(rc))
    # 如果连接成功，则订阅消息
    if rc == 0:
        client.subscribe([
            (MQTT_TOPIC, 1),
            (MQTT_TOPIC2, 1),
        ])
    else:
        print("Connection failed!")
        
def on_message(client, userdata, msg):
    print(f"Topic: {msg.topic}, Message: {msg.payload.decode()}")
    if(msg.topic == MQTT_TOPIC):
        q.append(msg.payload.decode())
    elif(msg.topic == MQTT_TOPIC2):
        if(msg.payload.decode()=="3"):
            exitFlag=True

def get_cluster(voice: str) -> str:
    if voice.startswith("S_"):
        return "volcano_icl"
    return "volcano_tts"

def is_audio_playing_linux():
    try:
        result = subprocess.run(
            ["pactl", "list", "sink-inputs"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True
        )
        return "state: RUNNING" in result.stdout
    except FileNotFoundError:
        print("PulseAudio 未安装或未运行")
        return False
    
async def request_tts(websocket):
    while not exitFlag:
        if not q:
            time.sleep(1)
            continue
        data = q.popleft() 
        # Prepare request payload
        request = {
            "app": {
                "appid": appInfo["appid"],
                "token": appInfo["access_token"],
                "cluster": appInfo["cluster"],
            },
            "user": {
                "uid": str(uuid.uuid4()),
            },
            "audio": {
                "voice_type": appInfo["voice_type"],
                "encoding": appInfo["encoding"],
            },
            "request": {
                "reqid": str(uuid.uuid4()),
                "text": data,
                "operation": "submit",
                "with_timestamp": "1",
                "extra_param": json.dumps(
                    {
                        "disable_markdown_filter": False,
                    }
                ),
            },
        }
        print("请求tts")
        # Send request
        await full_client_request(websocket, json.dumps(request).encode())  
        # Receive audio data
        audio_data = bytearray()
        command = [
          "aplay", "-D", "plughw:1,0", "-f", "S16_LE", 
          "-c", "1", "-r", "24000", "-t", "raw", "-"
        ]
        process = subprocess.Popen(command, stdin=subprocess.PIPE)
        while True:
            msg = await receive_message(websocket)  
            if msg.type == MsgType.FrontEndResultServer:
                continue
            elif msg.type == MsgType.AudioOnlyServer:
                #if is_audio_playing_linux():
                #    audio_data.extend(msg.payload)
                #else:
                # 通过管道传递给 aplay
                audio_data.extend(msg.payload)
                try:
                    #process.communicate(input=audio_data)  # 写入字节数据
                    #audio_data.clear()
                    
                    process.stdin.write(msg.payload)  # 发送音频数据
                    process.stdin.flush()
                    # audio_data.clear()
                except Exception as e:
                    print(f"播放失败: {e}")
                if msg.sequence < 0:  # Last message
                    client.publish(MQTT_TOPIC2, "1", qos=1)
                    break
            else:
                raise RuntimeError(f"TTS conversion failed: {msg}") 
        # Check if we received any audio data
        # if not audio_data:
            #raise RuntimeError("No audio data received")
            # continue    
        # Save audio file
        #filename = f"{args.voice_type}.{args.encoding}"
        #with open(filename, "wb") as f:
        #    f.write(audio_data)
        #logger.info(f"Audio received: {len(audio_data)}, saved to {filename}")
        process.stdin.close()  # 关闭 stdin，通知进程数据已发送完毕
        process.wait()

async def main():
    # 创建 MQTT 客户端
    global client
    client = mqtt.Client()
    client.on_connect = on_connect  # 绑定连接回调函数
    client.on_message = on_message
    try:
      # 连接 MQTT 服务器
      client.connect(MQTT_BROKER, MQTT_PORT, 60)
      # 启动循环（处理网络流量和回调）
      client.loop_start()
      client.publish(MQTT_TOPIC2, "1", qos=1)
    except Exception as e:
      print("Error:", e)

    # Determine cluster
    #cluster = appInfo["cluster"] if appInfo["cluster"] else get_cluster(appInfo["voice_type"])

    # Connect to server
    headers = {
        "Authorization": f"Bearer;{appInfo['access_token']}",
    }

    logger.info(f"Connecting to {appInfo['endpoint']} with headers: {headers}")
    websocket = await websockets.connect(
        appInfo["endpoint"], additional_headers=headers, max_size=10 * 1024 * 1024
    )
    logger.info(
        f"Connected to WebSocket server, Logid: {websocket.response.headers['x-tt-logid']}",
    )
    
    # 创建并启动线程
    #threading.Thread(target=request_tts).start()
    await request_tts(websocket)
   
    while not exitFlag:
        time.sleep(1)
    # 停止循环并断开连接
    # q.join()  # 等待队列任务完成
    client.loop_stop()
    client.disconnect()
    await websocket.close()
    logger.info("Connection closed") 

if __name__ == "__main__":
    import asyncio

    asyncio.run(main())
