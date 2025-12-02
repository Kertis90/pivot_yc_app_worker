import asyncio
import aiomysql
import configparser
import json
import re
import pulsar
import aiopulsar
import hashlib
import multiprocessing

from aiohttp import web
from admin_pulsar_m1 import admin_pulsar
from multidict import MultiDict
from loggerNS import init_logger
from wapi import wapi
from yc import yclients
from sms import sms
from time import time


class sender():

    def __init__(self) -> None:
        self.logger = init_logger()
        self.loop = asyncio.get_event_loop()
        config = configparser.ConfigParser()
        config.read("settings.ini")
        self.db = config['database']
        self.pulsar_count_main = int (config['application']['count_pulsar_main_workers'])
        self.pulsar_count_adds = int (config['application']['count_pulsar_adds_workers'])
        self.db_workers = bool(config['application']['database_workers'])
        self.timeout_main = int (config['application']['timeout_main'])
        self.timeout_adds = int (config['application']['timeout_adds'])
        self.timeout_worker = int (config['application']['timeout_worker'])
        self.clients_in_work_main = []
        self.clients_in_work_adds = []
        self.pulsar_url = config['application']['pulsar_url']
        self.topic = config['application']['topic']
        self.consumer_name = config['application']['consumer_name']
        self.producer_name = config['application']['producer_name']
        # self.runtime_clients = self.runtimeClientCreate()
        # loop = asyncio.get_event_loop()
        # loop.run_until_complete(self.runtimeClientCreate())
        self.queue_delete = []
        self.queue_is_active = []

    def startApi(self, loop):
        self.logger.info(f"Start API thread")
        self.app = web.Application()
        self.rotes_add()
        web.run_app(self.app, host='0.0.0.0', port=9182, keepalive_timeout=100, loop=loop)

    def rotes_add(self):

        routes = web.RouteTableDef()
        @routes.get('/clients/api/{method}')
        async def get_api(request):
            try:
                self.logger.debug(f"Start /clients/api request")
                inputHash = request.rel_url.query['hash']
                inputClient = request.rel_url.query['client']
                method = request.match_info['method']
                con = await aiomysql.connect(host=str(self.db['host']), 
                                    port=int(self.db['port']), 
                                    user=str(self.db['login']), 
                                    password=str(self.db['pass']), 
                                    db=str(self.db['name']), 
                                    charset='utf8mb4',
                                    cursorclass=aiomysql.cursors.DictCursor)
                cur = await con.cursor()
                await cur.execute("select value from settings where name = 'password_salt'")
                pass_salt = (await cur.fetchone())['value']
                check_hash = await self.md5_encode_with_salt(inputClient, pass_salt)
                if (check_hash != inputHash):
                    return web.Response(text=json.dumps({"error": True, "data": { "msg": "hash incorrect" }}),
                                        headers=MultiDict({'content-type': 'application/json'}),
                                        status=500)
                match method:
                    case "switchstatus":
                        self.logger.debug(f"Resume /clients/api request. Method {method}")
                        inputStatus = int(request.rel_url.query['status'])
                        if (inputStatus != 1): 
                            inputStatus = 0
                        inputType = str(request.rel_url.query['type'])
                        match inputType:
                            case "wa":
                                await self.runtimeClientUpdate(inputClient)
                            case "sms":
                                await self.runtimeClientUpdate(inputClient)
                            case "mailing":
                                await cur.execute("update clients_settings set mailing_status = %s where id = %s", (inputStatus, inputClient))
                                await con.commit()
                                await self.runtimeClientUpdate(inputClient)
                        return web.Response(text=json.dumps({"error": False, "data": { "msg": "Update status success", "status": inputStatus, "client": inputClient }}),
                                            headers=MultiDict({'content-type': 'application/json'}),
                                            status=200)
                    case "getcount":
                        self.logger.debug(f"Resume /clients/api request. Method {method}")
                        await cur.execute("select * from clients where id = %s", (inputClient))
                        client_izzi = await cur.fetchone()
                        if (not client_izzi):
                            return web.Response(text=json.dumps({"error": True, "data": { "msg": "Not found client" }}),
                                                headers=MultiDict({'content-type': 'application/json'}),
                                                status=404)

                        queue_main = await admin_pulsar().getStatsTopic(f"{self.topic.replace("persistent://", "")}_main/{client_izzi['token']}", f"main-{self.consumer_name}")
                        queue_main = int(queue_main['subscriptions'][f"main-{self.consumer_name}"]['msgBacklog'])
                        queue_adds = await admin_pulsar().getStatsTopic(f"{self.topic.replace("persistent://", "")}_adds/{client_izzi['token']}", f"adds-{self.consumer_name}")
                        queue_adds = int(queue_adds['subscriptions'][f"adds-{self.consumer_name}"]['msgBacklog'])
                        queue_queu = await admin_pulsar().getStatsTopic(f"{self.topic.replace("persistent://", "")}_queue/{client_izzi['token']}", f"queue-{self.consumer_name}")
                        queue_queu = int(queue_queu['subscriptions'][f"queue-{self.consumer_name}"]['msgBacklog'])
                        return web.Response(text=json.dumps({"error": False, "data": { "msg": "Success", "queue": (queue_main+queue_adds+queue_queu), "client": inputClient }}),
                                            headers=MultiDict({'content-type': 'application/json'}),
                                            status=200)
                    case "deletequeue":
                        self.logger.debug(f"Resume /clients/api request. Method {method}")
                        await cur.execute("select * from clients where id = %s", (inputClient))
                        client_izzi = await cur.fetchone()
                        if (not client_izzi):
                            return web.Response(text=json.dumps({"error": True, "data": { "msg": "Not found client" }}),
                                                headers=MultiDict({'content-type': 'application/json'}),
                                                status=404)
                        self.queue_delete.append(client_izzi['token'])
                        return web.Response(text=json.dumps({"error": False, "data": { "msg": "Delete queue success", "client": inputClient }}),
                                            headers=MultiDict({'content-type': 'application/json'}),
                                            status=200)
            except Exception as e:
                self.logger.error(f"Error /clients/api request. Message: {e}")
                return web.Response(text=json.dumps({"error": True, "data": { "msg": "Unknown error" }}),
                                    headers=MultiDict({'content-type': 'application/json'}),
                                    status=500)

        self.app.add_routes(routes)

    # async def start(self):
    #     self.logger.info(f"Start sender.py")
    #     self.loop = asyncio.get_event_loop()
    #     self.loop.create_task(self.startMain(), name=f"main_sender")

    async def startMain(self):
        if self.db_workers:
            self.logger.info(f"Start main sender thread")
            while True:
                try:
                    self.logger.info(f"Start main connect to db")
                    con = await aiomysql.connect(host=str(self.db['host']), 
                                        port=int(self.db['port']), 
                                        user=str(self.db['login']), 
                                        password=str(self.db['pass']), 
                                        db=str(self.db['name']), 
                                        charset='utf8mb4',
                                        cursorclass=aiomysql.cursors.DictCursor)
                    cur = await con.cursor()
                    try:
                        await cur.execute("select m.client_id from messages m where m.status = 0 \
                                    and (m.client_id in (select client_id from wapi_kreds where status = 1 and client_id = m.client_id) \
                                    or (m.client_id in (select client_id from sms_kreds where sms_count > 0))) \
                                    and (select timeto from clients where id = m.client_id) >= unix_timestamp(now()) \
                                    group by 1")
                    except Exception as e:
                        print(f"cur exc: {e}")
                    clients = await cur.fetchall()
                    self.logger.debug(f"clients: {clients}")
                    for c in clients:
                        if (c['client_id'] not in self.clients_in_work_main):
                            self.loop.create_task(self.work_main(c['client_id']), name=f"worker_{c['client_id']}")
                            self.clients_in_work_main.append(c['client_id'])
                    await cur.close()
                    con.close()
                    await asyncio.sleep(self.timeout_main)
                except Exception as e:
                    self.logger.error(f"Exception main: {e}")
                    await asyncio.sleep(self.timeout_main)

    async def startAdds(self):
        if self.db_workers:
            self.logger.info(f"Start adds sender thread")
            while True:
                try:
                    con = await aiomysql.connect(host=str(self.db['host']), 
                                        port=int(self.db['port']), 
                                        user=str(self.db['login']), 
                                        password=str(self.db['pass']), 
                                        db=str(self.db['name']), 
                                        charset='utf8mb4',
                                        cursorclass=aiomysql.cursors.DictCursor)
                    cur = await con.cursor()
                    await cur.execute("select m.client_id from messages m where m.status = 100 \
                                and (m.client_id in (select client_id from wapi_kreds where status = 1 and client_id = m.client_id) \
                                or (m.client_id in (select client_id from sms_kreds where sms_count > 0)))\
                                and m.client_id in (select client_id from clients_settings where mailing_status = 1 and client_id = m.client_id) \
                                and (select timeto from clients where id = m.client_id) >= unix_timestamp(now()) \
                                group by 1")
                    clients = await cur.fetchall()
                    for c in clients:
                        if (c['client_id'] not in self.clients_in_work_adds):
                            self.loop.create_task(self.work_adds(c['client_id']), name=f"worker_{c['client_id']}")
                            self.clients_in_work_adds.append(c['client_id'])
                    await cur.close()
                    con.close()
                    await asyncio.sleep(self.timeout_adds)
                except Exception as e:
                    self.logger.error(f"Exception adds: {e}")
                    await asyncio.sleep(self.timeout_adds)

    async def work_main(self, client_id):
        while True:
            try:
                # Тут ведем обработку сообщений - отправка!!!
                yc = yclients()
                self.logger.info(f"[main] work with client {client_id}")
                con = await aiomysql.connect(host=str(self.db['host']), 
                                    port=int(self.db['port']), 
                                    user=str(self.db['login']), 
                                    password=str(self.db['pass']), 
                                    db=str(self.db['name']), 
                                    charset='utf8mb4',
                                    cursorclass=aiomysql.cursors.DictCursor)
                cur = await con.cursor()

                await cur.execute("select * from clients where id = %s and unix_timestamp(now()) < timeto", 
                            (client_id))
                client = await cur.fetchone()
                await cur.execute("select id, yc_id, wa_id, client_id, phone, message, status, ceil(LENGTH(message)/70) as count_sms from messages \
                            where status = 0 and client_id = %s limit 1",
                            (client_id))
                message = await cur.fetchone()
                await cur.execute("select * from wapi_kreds where client_id = %s and status = 1", 
                            (client_id))
                kreds_whatsapp = await cur.fetchone()
                # await cur.execute("select * from max_kreds where client_id = %s and status = 1", 
                #             (client_id))
                # kreds_max = await cur.fetchone()
                await cur.execute("select * from sms_kreds where client_id = %s and sms_count > 0", 
                            (client_id))
                kreds_sms = await cur.fetchone()
                await cur.execute("select cascade_settings from clients_settings where client_id = %s", 
                            (client_id))
                try:
                    cascade_settings = json.loads((await cur.fetchone())['cascade_settings'])
                    cascade_settings_sorted = await self.sortCond(cascade_settings)
                except Exception as e:
                    self.logger.error(f"Sorted conditions: {e}")

                if (not client):
                    # Отправка в YC, что абонента либо нет, либо заблочен
                    await cur.execute("select * from clients where id = %s", 
                            (client_id))
                    client = await cur.fetchone()
                    if (len(client) > 0):
                        self.logger.error(f"Client in block")
                        await yc.sendResponse(client['token'], message['yc_id'], 52)
                    else:
                        self.logger.error(f"Not exist client. Ignore")

                    con.close()
                    self.clients_in_work_main.remove(client_id)
                    break

                send_flag = False
                already_send = False
                self.logger.debug(f"Sorted conditions: {cascade_settings_sorted}")
                for key, value in cascade_settings_sorted.items():
                    self.logger.debug(f"Work with channel {key}. Condition: {value}")
                    match key:
                        case "tg":
                            match int(value):
                                case 0:
                                    send_flag = False
                                case 1:
                                    pass
                                case 2:
                                    pass
                                case _:
                                    pass
                        case "wa":
                            match int(value):
                                case 0:
                                    send_flag = False
                                case 1:
                                    if (kreds_whatsapp):
                                        wap = wapi(**{"instance": kreds_whatsapp['instance'], "token": kreds_whatsapp['token']})
                                        if (len(message['phone']) > 17):
                                            check = {'existsWhatsapp': True}
                                        # elif (message['phone'] == '79149706315'):
                                        #     check = {'existsWhatsapp': False}
                                        else:
                                            check = await wap.CheckWhatsapp(message['phone'])
                                        self.logger.debug(f"Exist {message['phone']}: {check}")
                                        if "existsWhatsapp" in check:
                                            if (check['existsWhatsapp']):
                                                # Есть whatsap, высылаем сообщение
                                                send_wa = await wap.SendMessage(f"{message['phone']}@c.us", message['message'])
                                                if ("idMessage" in send_wa) or ("idQueue" in send_wa):
                                                    await cur.execute("update messages set status = 1, wa_id = %s where id = %s", 
                                                                (send_wa['idMessage'], message['id']))
                                                    await con.commit()
                                                    await yc.sendResponse(client['token'], message['yc_id'], 4)
                                                    self.logger.debug(f"Send message {key}. Result: {send_wa}")
                                                    send_flag = True
                                                    already_send = True
                                case 2:
                                    if (not send_flag and kreds_whatsapp):
                                        wap = wapi(**{"instance": kreds_whatsapp['instance'], "token": kreds_whatsapp['token']})
                                        if (len(message['phone']) > 17):
                                            check = {'existsWhatsapp': True}
                                        else:
                                            check = await wap.CheckWhatsapp(message['phone'])
                                        self.logger.debug(f"Exist {message['phone']}: {check}")
                                        if "existsWhatsapp" in check:
                                            if (check['existsWhatsapp']):
                                                # Есть whatsap, высылаем сообщение
                                                send_wa = await wap.SendMessage(f"{message['phone']}@c.us", message['message'])
                                                if ("idMessage" in send_wa) or ("idQueue" in send_wa):
                                                    await cur.execute("update messages set status = 1, wa_id = %s where id = %s", 
                                                                (send_wa['idMessage'], message['id']))
                                                    await con.commit()
                                                    await yc.sendResponse(client['token'], message['yc_id'], 4)
                                                    self.logger.debug(f"Send message {key}. Result: {send_wa}")
                                                    send_flag = True
                                                    already_send = True
                                case _:
                                    pass
                        case "sms":
                            match int(value):
                                case 0:
                                    send_flag = False
                                case 1:
                                    if (kreds_sms):
                                        sms_sender = sms()
                                        
                                        send_sms = await sms_sender.sendOne(message['phone'], message['message'])
                                        self.logger.debug(f"Send message {key}. Result: {send_sms}")
                                        if ("idMessage" in send_sms):
                                                if (not already_send):
                                                    await cur.execute("update messages set status = 1, wa_id = %s where id = %s", 
                                                                (send_sms['idMessage'], message['id']))
                                                await cur.execute("update sms_kreds set sms_count = sms_count - %s \
                                                            where client_id = %s", 
                                                            (message['count_sms'], client_id))
                                                await con.commit()
                                                await yc.sendResponse(client['token'], message['yc_id'], 4)
                                                self.logger.debug(f"Send message {key} success")
                                                send_flag = True
                                case 2:
                                    if (not send_flag and kreds_sms):
                                        sms_sender = sms()
                                        send_sms = await sms_sender.sendOne(message['phone'], message['message'])
                                        self.logger.debug(f"Send message {key}. Result: {send_sms}")
                                        if ("idMessage" in send_sms):
                                                if (not already_send):
                                                    await cur.execute("update messages set status = 1, wa_id = %s where id = %s", 
                                                                (send_sms['idMessage'], message['id']))
                                                await cur.execute("update sms_kreds set sms_count = sms_count - %s \
                                                            where client_id = %s", 
                                                            (message['count_sms'], client_id))
                                                await con.commit()
                                                await yc.sendResponse(client['token'], message['yc_id'], 4)
                                                self.logger.debug(f"Send message {key} sucsess")
                                                send_flag = True
                                case _:
                                    pass
                        # case "max":
                        #     match int(value):
                        #         case 0:
                        #             send_flag = False
                        #         case 1:
                        #             ...
                        #         case 2:
                        #             ...
                        #         case 3:
                        #             ...
                        #         case _:
                        #             ...

                # Апдейт статуса на неуспех
                if (not send_flag):
                    await cur.execute("update messages set status = 3, wa_id = %s where id = %s", 
                                ("Unknown_error", message['id']))
                    await con.commit()
                    await yc.sendResponse(client['token'], message['yc_id'], 2)
                    
                # Закрываем сессию и чистим список клиентов для отправки
                self.clients_in_work_main.remove(client_id)
                con.close()
                self.logger.info(f"[main] end work with client {client_id}")
                break
            except Exception as e:
                self.logger.error(f"Exception: {e}")
                try:
                    self.clients_in_work_main.remove(client_id)
                except Exception as e:
                    pass
                break

    async def work_adds(self, client_id):
        while True:
            try:
                # Тут ведем обработку сообщений - отправка!!!
                yc = yclients()
                self.logger.info(f"[adds] work with client {client_id}")
                con = await aiomysql.connect(host=str(self.db['host']), 
                                    port=int(self.db['port']), 
                                    user=str(self.db['login']), 
                                    password=str(self.db['pass']), 
                                    db=str(self.db['name']), 
                                    charset='utf8mb4',
                                    cursorclass=aiomysql.cursors.DictCursor)
                cur = await con.cursor()

                await cur.execute("select * from clients where id = %s and unix_timestamp(now()) < timeto", 
                            (client_id))
                client = await cur.fetchone()
                await cur.execute("select id, yc_id, wa_id, client_id, phone, message, status, ceil(LENGTH(message)/70) as count_sms from messages \
                            where status = 100 and client_id = %s limit 1",
                            (client_id))
                message = await cur.fetchone()
                await cur.execute("select * from wapi_kreds where client_id = %s and status = 1", 
                            (client_id))
                kreds_whatsapp = await cur.fetchone()
                await cur.execute("select * from sms_kreds where client_id = %s and sms_count > 0", 
                            (client_id))
                kreds_sms = await cur.fetchone()
                await cur.execute("select cascade_settings from clients_settings where client_id = %s", 
                            (client_id))
                cascade_settings = json.loads((await cur.fetchone())['cascade_settings'])
                cascade_settings_sorted = await self.sortCond(cascade_settings)

                if (not client):
                    # Отправка в YC, что абонента либо нет, лиюо заблочен
                    await cur.execute("select * from clients where id = %s", 
                            (client_id))
                    client = await cur.fetchone()
                    if (len(client) > 0):
                        self.logger.error(f"Client in block")
                        await yc.sendResponse(client['token'], message['yc_id'], 52)
                    else:
                        self.logger.error(f"Not exist client. Ignore")

                    con.close()
                    self.clients_in_work_adds.remove(client_id)
                    break

                send_flag = False
                already_send = False
                for key, value in cascade_settings_sorted.items():
                    self.logger.debug(f"Work with channel {key}. Condition: {value}")
                    match key:
                        case "tg":
                            match int(value):
                                case 0:
                                    send_flag = False
                                case 1:
                                    pass
                                case 2:
                                    pass
                                case _:
                                    pass
                        case "wa":
                            match int(value):
                                case 0:
                                    send_flag = False
                                case 1:
                                    if (kreds_whatsapp):
                                        wap = wapi(**{"instance": kreds_whatsapp['instance'], "token": kreds_whatsapp['token']})
                                        if (len(message['phone']) > 17):
                                            check = {'existsWhatsapp': True}
                                        # elif (message['phone'] == '79149706315'):
                                        #     check = {'existsWhatsapp': False}
                                        else:
                                            check = await wap.CheckWhatsapp(message['phone'])
                                        self.logger.debug(f"Exist {message['phone']}: {check}")
                                        if "existsWhatsapp" in check:
                                            if (check['existsWhatsapp']):
                                                # Есть whatsap, высылаем сообщение
                                                send_wa = await wap.SendMessage(f"{message['phone']}@c.us", message['message'])
                                                if ("idMessage" in send_wa) or ("idQueue" in send_wa):
                                                    await cur.execute("update messages set status = 1, wa_id = %s where id = %s", 
                                                                (send_wa['idMessage'], message['id']))
                                                    await con.commit()
                                                    await yc.sendResponse(client['token'], message['yc_id'], 4)
                                                    self.logger.debug(f"Send message {key}. Result: {send_wa}")
                                                    send_flag = True
                                                    already_send = True
                                case 2:
                                    if (not send_flag and kreds_whatsapp):
                                        wap = wapi(**{"instance": kreds_whatsapp['instance'], "token": kreds_whatsapp['token']})
                                        if (len(message['phone']) > 17):
                                            check = {'existsWhatsapp': True}
                                        else:
                                            check = await wap.CheckWhatsapp(message['phone'])
                                        self.logger.debug(f"Exist {message['phone']}: {check}")
                                        if "existsWhatsapp" in check:
                                            if (check['existsWhatsapp']):
                                                # Есть whatsap, высылаем сообщение
                                                send_wa = await wap.SendMessage(f"{message['phone']}@c.us", message['message'])
                                                if ("idMessage" in send_wa) or ("idQueue" in send_wa):
                                                    await cur.execute("update messages set status = 1, wa_id = %s where id = %s", 
                                                                (send_wa['idMessage'], message['id']))
                                                    await con.commit()
                                                    await yc.sendResponse(client['token'], message['yc_id'], 4)
                                                    self.logger.debug(f"Send message {key}. Result: {send_wa}")
                                                    send_flag = True
                                                    already_send = True
                                case _:
                                    pass
                        case "sms":
                            match int(value):
                                case 0:
                                    send_flag = False
                                case 1:
                                    if (kreds_sms):
                                        sms_sender = sms()
                                        send_sms = await sms_sender.sendOne(message['phone'], message['message'])
                                        self.logger.debug(f"Send message {key}. Result: {send_sms}")
                                        if ("idMessage" in send_sms):
                                                if (not already_send):
                                                    await cur.execute("update messages set status = 1, wa_id = %s where id = %s", 
                                                                (send_sms['idMessage'], message['id']))
                                                await cur.execute("update sms_kreds set sms_count = sms_count - %s \
                                                            where client_id = %s", 
                                                            (message['count_sms'], client_id))
                                                await con.commit()
                                                await yc.sendResponse(client['token'], message['yc_id'], 4)
                                                self.logger.debug(f"Send message {key} success")
                                                send_flag = True
                                case 2:
                                    if (not send_flag and kreds_sms):
                                        sms_sender = sms()
                                        send_sms = await sms_sender.sendOne(message['phone'], message['message'])
                                        self.logger.debug(f"Send message {key}. Result: {send_sms}")
                                        if ("idMessage" in send_sms):
                                                if (not already_send):
                                                    await cur.execute("update messages set status = 1, wa_id = %s where id = %s", 
                                                                (send_sms['idMessage'], message['id']))
                                                await cur.execute("update sms_kreds set sms_count = sms_count - %s \
                                                            where client_id = %s", 
                                                            (message['count_sms'], client_id))
                                                await con.commit()
                                                await yc.sendResponse(client['token'], message['yc_id'], 4)
                                                self.logger.debug(f"Send message {key} sucsess")
                                                send_flag = True
                                case _:
                                    pass

                # Апдейт статуса на неуспех
                if (not send_flag):
                    await cur.execute("update messages set status = 3, wa_id = %s where id = %s", 
                                ("Unknown_error", message['id']))
                    await con.commit()
                    await yc.sendResponse(client['token'], message['yc_id'], 2)
                
                # Закрываем сессию и чистим список клиентов для отправки
                self.clients_in_work_adds.remove(client_id)
                con.close()
                self.logger.info(f"[adds] end work with client {client_id}")
                break
            except Exception as e:
                self.logger.error(f"Exception: {e}")
                try:
                    self.clients_in_work_adds.remove(client_id)
                except Exception as e:
                    pass
                break


    async def startMain_pulsar(self, id: int = 1):
        self.logger.info(f"Start Main_pulsar thread")

        # Досыл сообщений из очереди
        if (id == 0):
            try:
                client_main = pulsar.Client(self.pulsar_url, logger=self.logger)
                consumer_main = client_main.subscribe(
                    re.compile(f"{self.topic}_main/.*"),
                    pattern_auto_discovery_period=1,
                    schema=pulsar.schema.StringSchema(),
                    subscription_name=f"main-{self.consumer_name}",
                    consumer_name=f"main-{self.consumer_name}",
                    consumer_type=pulsar.ConsumerType.Shared,
                    initial_position=pulsar.InitialPosition.Earliest,
                    batch_receive_policy=pulsar.ConsumerBatchReceivePolicy(max_num_message=-1, max_num_bytes=-1, timeout_ms=5000),
                    regex_subscription_mode=pulsar.RegexSubscriptionMode.PersistentOnly
                )
                msg_main = consumer_main.batch_receive()

                all_mass = {}
                while len(msg_main) > 0:
                    for m in msg_main:
                        json_data = json.loads(m.data())
                        json_data['token'] = m.topic_name().split("/")[-1]
                        if (json_data['token'] in self.queue_is_active and 
                            (self.runtime_clients[json_data['token']]["wapi"] == 1 or self.runtime_clients[json_data['token']]["sms"] == 1)):
                            all_mass[json_data['token']].append(json_data)
                            consumer_main.acknowledge(m)
                    msg_main = consumer_main.batch_receive()

                consumer_main.close()

                # start worker
                if (len(all_mass) > 0):
                    worker_proc = multiprocessing.Process(
                        name='Queue_main',
                        target=self.startQueueSend,
                        kwargs={'data_hook': f"{all_mass}", "type": "main"},
                        daemon=True
                    )
                    worker_proc.run()
            except Exception as e:
                self.logger.error(f"Error in queue send. Message: {e}")

        async with aiopulsar.connect(self.pulsar_url, logger=self.logger) as self.client_main:
            try:
                topics = f"{self.topic}_main/.*"
                async with self.client_main.subscribe(
                    re.compile(topics),
                    pattern_auto_discovery_period=1,
                    schema=pulsar.schema.StringSchema(),
                    subscription_name=f"main-{self.consumer_name}",
                    consumer_name=f"main-{self.consumer_name}",
                    consumer_type=pulsar.ConsumerType.Shared,
                    initial_position=pulsar.InitialPosition.Earliest,
                    regex_subscription_mode=pulsar.RegexSubscriptionMode.PersistentOnly
                ) as self.consumer_main:
                    while True:
                        try:
                            msg = await self.consumer_main.receive()
                            data_hook = json.loads(msg.data())
                            print(f"[{int(time())}] [main] {data_hook}")
                            self.logger.info(f"{id}-consumerMain. Incoming message: {data_hook}")

                            res = await self.sendMessage(data_hook, "main")

                            if res:
                                await self.consumer_main.acknowledge(msg)
                        except Exception as e:
                            await self.consumer_main.acknowledge(msg)
                            self.logger.error(f"{id}-consumerMain. Incoming message error. Message: {e}")
            except Exception as e:
                self.logger.error(f"Error in start Main_pulsar thread. Message: {e}")

    async def startAdds_pulsar(self, id: int = 1):
        self.logger.info(f"Start Adds_pulsar thread")

        # Досыл сообщений из очереди
        if (id == 0):
            try:
                client_adds = pulsar.Client(self.pulsar_url, logger=self.logger)
                consumer_adds = client_adds.subscribe(
                    re.compile(f"{self.topic}_adds/.*"),
                    pattern_auto_discovery_period=1,
                    schema=pulsar.schema.StringSchema(),
                    subscription_name=f"adds-{self.consumer_name}",
                    consumer_name=f"adds-{self.consumer_name}",
                    consumer_type=pulsar.ConsumerType.Shared,
                    initial_position=pulsar.InitialPosition.Earliest,
                    batch_receive_policy=pulsar.ConsumerBatchReceivePolicy(max_num_message=-1, max_num_bytes=-1, timeout_ms=5000),
                    regex_subscription_mode=pulsar.RegexSubscriptionMode.PersistentOnly
                )
                msg_adds = consumer_adds.batch_receive()
                

                all_mass = {}
                while len(msg_adds) > 0:
                    for m in msg_adds:
                        json_data = json.loads(m.data())
                        json_data['token'] = m.topic_name().split("/")[-1]
                        if (self.runtime_clients[json_data['token']]["mailing"] == 1 and 
                            json_data['token'] in self.queue_is_active and 
                            (self.runtime_clients[json_data['token']]["wapi"] == 1 or self.runtime_clients[json_data['token']]["sms"] == 1)):
                            if (json_data['token'] not in all_mass): all_mass[json_data['token']] = []
                            all_mass[json_data['token']].append(json_data)
                            consumer_adds.acknowledge(m)
                    msg_adds = consumer_adds.batch_receive()

                consumer_adds.close()
                
                # start worker
                if (len(all_mass) > 0):
                    worker_proc = multiprocessing.Process(
                        name='Queue_adds',
                        target=self.startQueueSend,
                        kwargs={'data_hook': f"{all_mass}", "type": "adds"},
                        daemon=True
                    )
                    worker_proc.run()
                # print(self.runtime_clients)
                # print(self.queue_is_active)
            except Exception as e:
                print(f"Error in queue send. Message: {e}")
                self.logger.error(f"Error in queue send. Message: {e}")

        async with aiopulsar.connect(self.pulsar_url, logger=self.logger) as self.client_adds:
            try:
                topics = f"{self.topic}_adds/.*"
                async with self.client_adds.subscribe(
                    re.compile(topics),
                    pattern_auto_discovery_period=1,
                    schema=pulsar.schema.StringSchema(),
                    subscription_name=f"adds-{self.consumer_name}",
                    consumer_name=f"adds-{self.consumer_name}",
                    consumer_type=pulsar.ConsumerType.Shared,
                    initial_position=pulsar.InitialPosition.Earliest,
                    regex_subscription_mode=pulsar.RegexSubscriptionMode.PersistentOnly
                ) as self.consumer_adds:
                    i = 0
                    while True:
                        try:
                            msg = await self.consumer_adds.receive()
                            data_hook = json.loads(msg.data())
                            print(f"[{int(time())}] [adds] {i}")
                            self.logger.info(f"{id}-consumerAdds. Incoming message: {data_hook}")
                            i = i + 1
                            res = await self.sendMessage(data_hook, "adds")
                            if res:
                                await self.consumer_adds.acknowledge(msg)
                        except Exception as e:
                            await self.consumer_adds.acknowledge(msg)
                            self.logger.error(f"{id}-consumerAdds. Incoming message error. Message: {e}")
            except Exception as e:
                print(e)

    # Активируем отправку при включении досыла из фрейма, либо получение оплаты за ТП/СМС, либо старт проги и досыл по всем
    def startQueueSend(self, data_hook, type = "main"):
        self.logger.info(f"Start Main_pulsar thread")
        print(f"[{int(time())}] Type: {type}. startQueueSend: {data_hook}")
        match type:
            case "adds":
                pass
            case "main":
                pass
            case _:
                pass

    async def worker(self, id: int = 1):
        self.logger.info(f"Start worker thread")
        while True:
            try:
                con = await aiomysql.connect(host=str(self.db['host']), 
                                    port=int(self.db['port']), 
                                    user=str(self.db['login']), 
                                    password=str(self.db['pass']), 
                                    db=str(self.db['name']), 
                                    charset='utf8mb4',
                                    cursorclass=aiomysql.cursors.DictCursor)
                cur = await con.cursor()
                await cur.execute("select id, token from clients where timeto >= unix_timestamp(now())")
                clients = await cur.fetchall()
                con.close()
                array = []
                for c in clients:
                    array.append(c['token'])
                self.queue_is_active = array
                # self.logger.info(f"queue_is_active: {self.queue_is_active}")
                # print(f"self.queue_is_active: {self.queue_is_active}")
                await asyncio.sleep(int(self.timeout_worker))
            except Exception as e:
                await asyncio.sleep(int(self.timeout_worker))
                self.logger.error(f"Exception {e} in worker. Retry...")

    async def sortCond(self, array: dict):
        new_array = {}
        for i in range(0, len(array)):
            for key, value in array.items():
                if (int(value) == i):
                    new_array[key] = i
        return new_array

    async def md5_encode_with_salt(self, input_string, salt):
        # Combine the input string and salt
        combined_string = f"{input_string}:{salt}"
        
        # Encode the combined string to bytes
        encoded_string = combined_string.encode('utf-8')
        
        # Create an MD5 hash object
        md5_hash = hashlib.md5()
        
        # Update the hash object with the encoded string
        md5_hash.update(encoded_string)
        
        # Get the hexadecimal representation of the hash
        md5_hex = md5_hash.hexdigest()
        
        return md5_hex 

    async def runtimeClientCreate(self):
        runtime_clients = {}
        con = await aiomysql.connect(host=str(self.db['host']), 
                            port=int(self.db['port']), 
                            user=str(self.db['login']), 
                            password=str(self.db['pass']), 
                            db=str(self.db['name']), 
                            charset='utf8mb4',
                            cursorclass=aiomysql.cursors.DictCursor)
        cur = await con.cursor()
        await cur.execute("select id from clients")
        clients = await cur.fetchall()
        for c in clients:
            await cur.execute("SELECT w.status as wapi, if(s.sms_count > 0, 1, 0) as sms, c.mailing_status as mailing, cl.token as token, cl.id as id FROM wapi_kreds w \
                        join sms_kreds s on s.client_id = w.client_id \
                        join clients_settings c on c.client_id = w.client_id \
                        join clients cl on cl.id = c.client_id \
                        where w.client_id = %s", (c['id']))
            client = await cur.fetchone()
            token = client['token']
            del client['token']
            runtime_clients[token] = client
        self.runtime_clients = runtime_clients
        return runtime_clients

    async def runtimeClientUpdate(self, client_id):
        con = await aiomysql.connect(host=str(self.db['host']), 
                            port=int(self.db['port']), 
                            user=str(self.db['login']), 
                            password=str(self.db['pass']), 
                            db=str(self.db['name']), 
                            charset='utf8mb4',
                            cursorclass=aiomysql.cursors.DictCursor)
        cur = await con.cursor()
        await cur.execute("SELECT w.status as wapi, if(s.sms_count > 0, 1, 0) as sms, c.mailing_status as mailing, cl.token as token, cl.id as id FROM wapi_kreds w \
                    join sms_kreds s on s.client_id = w.client_id \
                    join clients_settings c on c.client_id = w.client_id \
                    join clients cl on cl.id = c.client_id \
                    where w.client_id = %s", (client_id))
        client = await cur.fetchone()
        token = client['token']
        self.runtime_clients[token] = cur.fetchone()

    async def sendMessage(self, data_hook, type="main"):
        yc_id = data_hook['destination_params'][0]['id']
        phone = data_hook['destination_params'][0]['phone']
        dispatch_type = data_hook['dispatch_type']
        text = data_hook['text']
        count_sms = 5
        delivery_callback_url = data_hook['delivery_callback_url']
        token = delivery_callback_url.split('/')[-1]
        # Тут ведем обработку сообщений - отправка!!!
        yc = yclients()
        con = await aiomysql.connect(host=str(self.db['host']), 
                            port=int(self.db['port']), 
                            user=str(self.db['login']), 
                            password=str(self.db['pass']), 
                            db=str(self.db['name']), 
                            charset='utf8mb4',
                            cursorclass=aiomysql.cursors.DictCursor)
        cur = await con.cursor()

        await cur.execute("select * from clients where token = %s and unix_timestamp(now()) < timeto", 
                    (token))
        client = await cur.fetchone()
        self.logger.info(f"[{type}] work with client {client['id']}")

        if (not client):
            self.logger.error(f"Not exist active client with this token {token}")
            await yc.sendResponse(token, yc_id, 52)
            # Тут надо переместить сообщение в queue - неоплаченный
            return web.Response(text=json.dumps({"error": True, "msg": "Not exist client or client in block"}),
                                headers=MultiDict({'content-type': 'application/json'}),
                                status=400)

        # Остановка обработки
        if (data_hook['delivery_callback_url'].split('/')[-1] not in self.queue_is_active):
            return False
        else:
            if (self.runtime_clients[client['token']]["mailing"] == 0 and type == "adds"):
                return False

        # Отправка в очередь
        # if (data_hook['delivery_callback_url'].split('/')[-1] not in self.queue_is_active or self.runtime_clients[int(client['id'])]["mailing"] == 0):
        #     # Отправляем в очередь только adds
        #     if (type == "adds"):
        #         # # async with aiopulsar.connect(self.pulsar_url, logger=self.logger) as self.client_adds:
        #         # #     try:
        #         # #         topic = f"{self.topic}_queue/{token}"
        #         # #         async with self.client_adds.subscribe(
        #         # #             topic,
        #         # #             producer_name=f"{self.producer_name}/{topic}",
        #         # #             schema=pulsar.schema.StringSchema()
        #         # #         ) as producer_adds:
        #         # #             try:
        #         # #                 await producer_adds.send(json.dumps(data_hook))
        #         # #                 await producer_adds.close()
        #         # #             except Exception as e:
        #         # #                 self.logger.error(f"{id}-producer_adds. Message send error. Message: {e}")
        #         # #         await yc.sendResponse(client['token'], yc_id, 8)
        #         # #     except Exception as e:
        #         # #         self.logger.error(f"Error in start producer_adds thread. Message: {e}")
        #         # try:
        #         #     topic = f"{self.topic}_queue/{token}"
        #         #     producer = pulsar.Client(self.pulsar_url, logger=self.logger).create_producer(
        #         #         topic,
        #         #         producer_name=f"{self.producer_name}/{topic}",
        #         #         schema=pulsar.schema.StringSchema()
        #         #     )
        #         #     try:
        #         #         producer.send(json.dumps(data_hook))
        #         #         producer.close()
        #         #     except Exception as e:
        #         #         self.logger.error(f"{id}-producer_adds. Message send error. Message: {e}")
        #         # except Exception as e:
        #         #     self.logger.error(f"Error in start producer_adds thread. Message: {e}")
        #         return

        await cur.execute("select * from wapi_kreds where client_id = %s and status = 1", 
                    (client['id']))
        kreds_whatsapp = await cur.fetchone()

        await cur.execute("select * from sms_kreds where client_id = %s and sms_count > 0", 
                    (client['id']))
        kreds_sms = await cur.fetchone()

        await cur.execute("select cascade_settings from clients_settings where client_id = %s", 
                    (client['id']))
        cascade_settings = json.loads((await cur.fetchone())['cascade_settings'])
        cascade_settings_sorted = await self.sortCond(cascade_settings)

        send_flag = False
        already_send = False
        for key, value in cascade_settings_sorted.items():
            self.logger.debug(f"Work with channel {key}. Condition: {value}")
            match key:
                case "tg":
                    match int(value):
                        case 0:
                            send_flag = False
                        case 1:
                            pass
                        case 2:
                            pass
                        case _:
                            pass
                case "wa":
                    match int(value):
                        case 0:
                            send_flag = False
                        case 1:
                            if (kreds_whatsapp):
                                wap = wapi(**{"instance": kreds_whatsapp['instance'], "token": kreds_whatsapp['token']})
                                if (len(phone) > 17):
                                    check = {'existsWhatsapp': True}
                                # elif (message['phone'] == '79149706315'):
                                #     check = {'existsWhatsapp': False}
                                else:
                                    check = await wap.CheckWhatsapp(phone)
                                self.logger.debug(f"Exist {phone}: {check}")
                                if "existsWhatsapp" in check:
                                    if (check['existsWhatsapp']):
                                        # Есть whatsap, высылаем сообщение
                                        send_wa = await wap.SendMessage(f"{phone}@c.us", text)
                                        if ("idMessage" in send_wa) or ("idQueue" in send_wa):
                                            await cur.execute("insert into messages (yc_id, wa_id, client_id, phone, message, status, reason) \
                                                        values (%s, %s, %s, %s, %s, %s, %s)", (yc_id, send_wa['idMessage'], client['id'], phone, 
                                                                                                text, 1, None))
                                            await con.commit()
                                            await yc.sendResponse(client['token'], yc_id, 4)
                                            self.logger.debug(f"Send message {key}. Result: {send_wa}")
                                            send_flag = True
                                            already_send = True
                        case 2:
                            if (not send_flag and kreds_whatsapp):
                                wap = wapi(**{"instance": kreds_whatsapp['instance'], "token": kreds_whatsapp['token']})
                                if (len(phone) > 17):
                                    check = {'existsWhatsapp': True}
                                else:
                                    check = await wap.CheckWhatsapp(phone)
                                self.logger.debug(f"Exist {phone}: {check}")
                                if "existsWhatsapp" in check:
                                    if (check['existsWhatsapp']):
                                        # Есть whatsap, высылаем сообщение
                                        send_wa = await wap.SendMessage(f"{phone}@c.us", text)
                                        if ("idMessage" in send_wa) or ("idQueue" in send_wa):
                                            await cur.execute("insert into messages (yc_id, wa_id, client_id, phone, message, status, reason) \
                                                        values (%s, %s, %s, %s, %s, %s, %s)", (yc_id, send_wa['idMessage'], client['id'], phone, 
                                                                                                text, 1, None))
                                            await con.commit()
                                            await yc.sendResponse(client['token'], yc_id, 4)
                                            self.logger.debug(f"Send message {key}. Result: {send_wa}")
                                            send_flag = True
                                            already_send = True
                        case _:
                            pass
                case "sms":
                    match int(value):
                        case 0:
                            send_flag = False
                        case 1:
                            if (kreds_sms):
                                sms_sender = sms()
                                send_sms = await sms_sender.sendOne(phone, text)
                                self.logger.debug(f"Send message {key}. Result: {send_sms}")
                                if ("idMessage" in send_sms):
                                        if (not already_send):
                                            await cur.execute("insert into messages (yc_id, wa_id, client_id, phone, message, status, reason) \
                                                        values (%s, %s, %s, %s, %s, %s, %s)", (yc_id, send_sms['idMessage'], client['id'], phone, 
                                                                                                text, 1, None))
                                        await cur.execute("update sms_kreds set sms_count = sms_count - %s \
                                                    where client_id = %s", 
                                                    (count_sms, client['id']))
                                        await con.commit()
                                        await yc.sendResponse(client['token'], yc_id, 4)
                                        self.logger.debug(f"Send message {key} success")
                                        send_flag = True
                        case 2:
                            if (not send_flag and kreds_sms):
                                sms_sender = sms()
                                send_sms = await sms_sender.sendOne(phone, text)
                                self.logger.debug(f"Send message {key}. Result: {send_sms}")
                                if ("idMessage" in send_sms):
                                        if (not already_send):
                                            await cur.execute("insert into messages (yc_id, wa_id, client_id, phone, message, status, reason) \
                                                        values (%s, %s, %s, %s, %s, %s, %s)", (yc_id, send_sms['idMessage'], client['id'], phone, 
                                                                                                text, 1, None))
                                        await cur.execute("update sms_kreds set sms_count = sms_count - %s \
                                                    where client_id = %s", 
                                                    (count_sms, client['id']))
                                        await con.commit()
                                        await yc.sendResponse(client['token'], yc_id, 4)
                                        self.logger.debug(f"Send message {key} sucsess")
                                        send_flag = True
                        case _:
                            pass

        # Апдейт статуса на неуспех
        if (not send_flag):
            await cur.execute("insert into messages (yc_id, wa_id, client_id, phone, message, status, reason) \
                        values (%s, %s, %s, %s, %s, %s, %s)", (yc_id, "Unknown_error", client['id'], phone, 
                                                                text, 1, None))
            await con.commit()
            await yc.sendResponse(client['token'], yc_id, 2)
        
        # Закрываем сессию и чистим список клиентов для отправки
        con.close()
        self.logger.info(f"[{type}] end work with client {client['id']}")
        return True

async def startAll():
    config = configparser.ConfigParser()
    config.read("settings.ini")
    sender_all = sender()

    asyncio.create_task(sender_all.worker(), name=f"WORKER")

    if (int(config['application']['database_workers']) > 0):
        asyncio.create_task(sender_all.startMain(), name=f"main_sender")
        asyncio.create_task(sender_all.startAdds(), name=f"adds_sender")

if __name__=='__main__':
    asyncio.run(startAll())

# if __name__=='__main__':
#     config = configparser.ConfigParser()
#     config.read("settings.ini")
#     loop = asyncio.get_event_loop()
#     sender_all = sender()

#     loop.create_task(sender_all.worker(), name=f"WORKER")

#     if (int(config['application']['database_workers']) > 0):
#         loop.create_task(sender_all.startMain(), name=f"main_sender")
#         loop.create_task(sender_all.startAdds(), name=f"adds_sender")

#     # # Запуск воркеров main для работы с pulsar
#     # for i in range(int (config['application']['count_pulsar_main_workers'])):
#     #     loop.create_task(sender.startMain_pulsar(i), name=f"{i}_main_sender_pulsar")

#     # # Запуск воркеров adds для работы с pulsar
#     # for i in range(int (config['application']['count_pulsar_adds_workers'])):
#     #     loop.create_task(sender.startAdds_pulsar(i), name=f"{i}_adds_sender_pulsar")

#     # loop.create_task(sender.startApi(loop = loop), name="API")
#     loop.run_forever()

# async def main():
#     config = configparser.ConfigParser()
#     config.read("settings.ini")
    
#     sender_all = sender()
    
#     # Создаем задачи
#     tasks = []
#     tasks.append(asyncio.create_task(sender_all.worker(), name="WORKER"))
    
#     if int(config['application']['database_workers']) > 0:
#         tasks.append(asyncio.create_task(sender_all.startMain(), name="main_sender"))
#         tasks.append(asyncio.create_task(sender_all.startAdds(), name="adds_sender"))
    
#     # Ожидаем завершения всех задач
#     await asyncio.gather(*tasks, return_exceptions=True)

# if __name__ == '__main__':
#     # Запускаем основную корутину
#     asyncio.run(main())