import xml.etree.ElementTree as et
import aiohttp
import configparser
import random
import time

class sms():

    def __init__(self):
        config = configparser.ConfigParser()
        config.read("settings.ini")
        self.ip1 = config['sms']['ip1']
        self.ip2 = config['sms']['ip2']
        self.ip3 = config['sms']['ip3']
        self.uname = config['sms']['login']
        self.pwd = config['sms']['pass']
        self.lines = config['sms']['lines'].split(",")

    async def sendOne(self, num: str, msg, line = None, rand = None, type = 'sms'):
        msg = msg.replace("\r","")
        msg = msg.replace("\n"," ")
        if (not line):
            line = int(random.choice(self.lines))
        if (not rand):
            rand = random.randint(1000000,19999999)

        # Проверка, что номер in Russia
        if (num[0:2] not in ["79", "89"] or len(num) != 11):
            return {"error": True, "msg": "number not in Russia"}

        if (num[0] == "7"):
            num = list(num)
            num[0] = "8"
            num = ''.join(map(str, num))

        if (line < 9):
            lineSend = line
            url = self.ip1
        elif (line > 8 and line < 17):
            lineSend = line - 8
            url = self.ip2
        elif (line > 16):
            lineSend = line - 16
            url = self.ip3
        self.lasturl = url
        self.lastline = lineSend
        data = {
            'line': str(lineSend),
            'smskey': str(rand),
            'action': type,
            'telnum': str(num),
            'smscontent': str(msg),
            'send': 'Send'
        }
        # requests.post(url, data=data, auth=(self.uname, self.pwd), timeout=2)
        async with aiohttp.ClientSession() as session:
            try:
                async with session.post(
                    url=url,
                    data=data,
                    auth=aiohttp.BasicAuth(self.uname, self.pwd),
                    timeout=aiohttp.ClientTimeout(total=2)
                ) as response:
                    ...
            except Exception as e:
                ...

        return {"error": False, "idMessage": f"{line}_{rand}", "msg": "Send in progress"}
    
    def getParams(self):
        return {"url": self.lasturl, "line": self.lastline}
    