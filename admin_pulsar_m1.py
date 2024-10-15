import aiohttp
import json


class admin_pulsar():

    def __init__(self):
        self.url = "http://95.163.221.169:8081/admin/v2"

    async def getAllTopics(self, path = 'm1/yclients_messages'):
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{self.url}/persistent/{path}") as resp:
                status_code = resp.status
                body = await resp.text()
                return json.loads(body)
            
    async def deleteTopic(self, topic, force: bool = True):
        print(topic)
        async with aiohttp.ClientSession() as session:
            async with session.delete(f"{self.url}/persistent/{topic}?force={force}") as resp:
                status_code = resp.status
                print(status_code)
                body = await resp.text()
                return body
            
    async def trottleTopic(self, topic, data):
        async with aiohttp.ClientSession() as session:
            async with session.post(f"{self.url}/persistent/{topic}/dispatchRate", json=data) as resp:
                status_code = resp.status
                body = await resp.text()
                print(f"body: {body}. status_code: {status_code}")
                return body
    
    async def delayConsumer(self, consumer, data):
        async with aiohttp.ClientSession() as session:
            async with session.patch(f"{self.url}/persistent/consumers/{consumer}", json=data) as resp:
                status_code = resp.status
                body = await resp.text()
                print(f"body: {body}. status_code: {status_code}")
                return body
    
    async def delayedDelivery(self, topic, data):
        async with aiohttp.ClientSession() as session:
            async with session.post(f"{self.url}/persistent/{topic}/delayedDelivery", json=data) as resp:
                status_code = resp.status
                body = await resp.text()
                return body
            
    async def getStatsTopic(self, topic, subscriber):
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{self.url}/persistent/{topic}/stats") as resp:
                status_code = resp.status
                try:
                    body = json.loads(await resp.text())
                    if ("subscriptions" not in body):
                        body = {
                            "subscriptions": {
                                f"{subscriber}": {
                                    "msgBacklog": 0
                                }
                            }
                        }
                    if f"{subscriber}" not in body['subscriptions']:
                        body['subscriptions'][f"{subscriber}"]['msgBacklog'] = body['msgInCounter'] - body['msgOutCounter']
                except Exception as e:
                    body = {
                        "subscriptions": {
                            f"{subscriber}": {
                                "msgBacklog": 0
                            }
                        }
                    }
                return body