import asyncio
import aiohttp


class yclients():

    def __init__(self) -> None:
        pass

    async def sendResponse(self, token, yc_id, status_code):
        url = f"https://yclients.com/smsprovider/status/callback/{token}"
        data = []
        data.append ({
            'id': yc_id,
            'status': status_code
        })
        response = await self.runTask(url, data, 2)
        return response

    async def runTask(self, url, data, timeout):
        async with aiohttp.ClientSession() as session:
            async with session.post(url, json=data, timeout=timeout) as respo:
                resp = await respo.json()
        return resp