import asyncio
import aiohttp
import json

class max():
    
    def __init__(self, **kwargs):
        self.instance = str(kwargs['instance'])
        self.token = str(kwargs['token'])
        self.url = "https://api-max.ru"
    
    async def SendMessage(self, max_id, message):
        try:
            url = f"{self.url}/maxInstance{self.instance}/{self.token}/sendMessage"
            params = {
                "chat_id": max_id,
                "message": message
            }
            tasks = []
            task = asyncio.ensure_future(self.runTask(url, params, 10))
            tasks.append(task)
            response = await asyncio.gather(*tasks)
            resp = response[0]
        except Exception as e:
            resp = {"status": "error", "msg": "Error. Timeout mb? Error: "+str(e)}
            resp = json.dumps(resp)
        return resp

    async def CheckMax(self, phoneNumber):
        params = {
            "phone": f"+{phoneNumber}"
        }
        try:
            url = f"{self.url}/maxInstance{self.instance}/{self.token}/searchByPhone"
            tasks = []
            task = asyncio.ensure_future(self.runTask(url, params, 10))
            tasks.append(task)
            response = await asyncio.gather(*tasks)
            resp = response[0]
        except Exception as e:
            resp = {"status": "error", "msg": "Error. Timeout mb? Error: "+str(e), "url": f"{self.url}/maxInstance{self.instance}/{self.token}/searchByPhone", "data": str(params)}
            resp = json.dumps(resp)
        return resp

    async def runTask(self, url, data, timeout):
        async with aiohttp.ClientSession() as session:
            async with session.post(url, json=data, timeout=timeout) as respo:
                resp = await respo.json()
        return resp