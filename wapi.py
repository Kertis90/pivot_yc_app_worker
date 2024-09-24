import asyncio
import aiohttp
import json

class wapi():
    
    def __init__(self, **kwargs):
        self.instance = str(kwargs['instance'])
        self.token = str(kwargs['token'])
        self.url = "https://api.wapi.link"
    
    async def SendMessage(self, chat_id, message):
        if ( len(chat_id) > 22 ):
            chat_id = chat_id.replace("c", "g")
        params = {
            "chatId": chat_id,
            "message": message
        }
        try:
            url = f"{self.url}/waInstance{self.instance}/SendMessage/{self.token}"
            tasks = []
            task = asyncio.ensure_future(self.runTask(url, params, 10))
            tasks.append(task)
            response = await asyncio.gather(*tasks)
            resp = response[0]
        except Exception as e:
            resp = {"status": "error", "msg": "Error. Timeout mb? Error: "+str(e)}
            resp = json.dumps(resp)
        return resp
    
    async def Sendfile(self, chat_id, message, fileUrl):
        params = {
            "chatId": chat_id,
            "urlFile": fileUrl
        }
        if (len(str(message)) > 1):
            params['caption'] = message
        try:
            url = f"{self.url}/waInstance{self.instance}/SendFileByUrl/{self.token}"
            tasks = []
            task = asyncio.ensure_future(self.runTask(url, params, 10))
            tasks.append(task)
            response = await asyncio.gather(*tasks)
            resp = response[0]
        except Exception as e:
            resp = {"status": "error", "msg": "Error. Timeout mb? Error: "+str(e)}
            resp = json.dumps(resp)
        return resp

    async def CheckWhatsapp(self, phoneNumber):
        params = {
            "phoneNumber": str(phoneNumber)
        }
        try:
            url = f"{self.url}/waInstance{self.instance}/CheckWhatsapp/{self.token}"
            tasks = []
            task = asyncio.ensure_future(self.runTask(url, params, 10))
            tasks.append(task)
            response = await asyncio.gather(*tasks)
            resp = response[0]
        except Exception as e:
            resp = {"status": "error", "msg": "Error. Timeout mb? Error: "+str(e), "url": f"{self.url}/waInstance{self.instance}/CheckWhatsapp/{self.token}", "data": str(params)}
            resp = json.dumps(resp)
        return resp

    async def runTask(self, url, data, timeout):
        async with aiohttp.ClientSession() as session:
            async with session.post(url, json=data, timeout=timeout) as respo:
                resp = await respo.json()
        return resp