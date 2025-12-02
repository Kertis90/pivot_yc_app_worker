import asyncio
import aiomysql
import configparser
import json

from loggerNS import init_logger
from wapi import wapi
from max import max
from yc import yclients
from sms import sms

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
        self.clients_in_work_main = []
        self.clients_in_work_adds = []

    async def start(self):
        self.logger.info(f"Start sender.py")
        self.loop = asyncio.get_event_loop()
        self.loop.create_task(self.startMain(), name=f"main_sender")

    async def startMain(self):
        if self.db_workers:
            self.logger.info(f"Start main sender thread")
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
                    await cur.execute("select m.client_id from messages m where m.status = 0 \
                                and (m.client_id in (select client_id from wapi_kreds where status = 1 and client_id = m.client_id) \
                                or (m.client_id in (select client_id from sms_kreds where sms_count > 0))) \
                                and (select timeto from clients where id = m.client_id) >= unix_timestamp(now()) \
                                group by 1")
                    clients = await cur.fetchall()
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
                await cur.execute("select * from max_kreds where client_id = %s and status = 1", 
                            (client_id))
                kreds_max = await cur.fetchone()
                await cur.execute("select * from sms_kreds where client_id = %s and sms_count > 0", 
                            (client_id))
                kreds_sms = await cur.fetchone()
                await cur.execute("select cascade_settings from clients_settings where client_id = %s", 
                            (client_id))
                cascade_settings = json.loads((await cur.fetchone())['cascade_settings'])
                cascade_settings_sorted = await self.sortCond(cascade_settings)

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

                    await cur.close()
                    con.close()
                    self.clients_in_work_main.remove(client_id)
                    break

                self.logger.debug(f"cascade_settings_sorted: {cascade_settings_sorted}")
                send_flag = False
                send_level = 1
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
                                case 3:
                                    pass
                                case _:
                                    pass
                        case "wa":
                            match int(value):
                                case 0:
                                    send_flag = False
                                case 1:
                                    send_level = int(value)
                                    if (kreds_whatsapp):
                                        wap = wapi(**{"instance": kreds_whatsapp['instance'], "token": kreds_whatsapp['token']})
                                        if (len(message['phone']) > 17):
                                            check = {'existsWhatsapp': True}
                                        # elif (message['phone'] == '79149706315'):
                                        #     check = {'existsWhatsapp': False}
                                        else:
                                            check = await wap.CheckWhatsapp(message['phone'])
                                        self.logger.debug(f"Exist whatsapp {message['phone']}: {check}")
                                        if "existsWhatsapp" in check:
                                            if (check['existsWhatsapp']):
                                                # Есть whatsap, высылаем сообщение
                                                send_wa = await wap.SendMessage(f"{message['phone']}@c.us", message['message'])
                                                if ("idMessage" in send_wa) or ("idQueue" in send_wa):
                                                    await cur.execute("update messages set status = 1, wa_id = %s where id = %s", 
                                                                (send_wa['idMessage'], message['id']))
                                                    await con.commit()
                                                    await yc.sendResponse(client['token'], message['yc_id'], 4)
                                                    self.logger.debug(f"Send whatsapp message {key}. Result: {send_wa}")
                                                    send_flag = True
                                                    already_send = True
                                case 2 | 3:
                                    if (not send_flag and kreds_whatsapp) or \
                                       (kreds_whatsapp and send_flag and send_level == int(value)):
                                        wap = wapi(**{"instance": kreds_whatsapp['instance'], "token": kreds_whatsapp['token']})
                                        if (len(message['phone']) > 17):
                                            check = {'existsWhatsapp': True}
                                        else:
                                            check = await wap.CheckWhatsapp(message['phone'])
                                        self.logger.debug(f"Exist whatsapp {message['phone']}: {check}")
                                        if "existsWhatsapp" in check:
                                            if (check['existsWhatsapp']):
                                                # Есть whatsap, высылаем сообщение
                                                send_wa = await wap.SendMessage(f"{message['phone']}@c.us", message['message'])
                                                if ("idMessage" in send_wa) or ("idQueue" in send_wa):
                                                    await cur.execute("update messages set status = 1, wa_id = %s where id = %s", 
                                                                (send_wa['idMessage'], message['id']))
                                                    await con.commit()
                                                    await yc.sendResponse(client['token'], message['yc_id'], 4)
                                                    self.logger.debug(f"Send whatsapp message {key}. Result: {send_wa}")
                                                    send_flag = True
                                                    already_send = True
                                    send_level = int(value)
                                case _:
                                    pass
                        case "sms":
                            match int(value):
                                case 0:
                                    send_flag = False
                                case 1:
                                    send_level = int(value)
                                    if (kreds_sms):
                                        sms_sender = sms()
                                        send_sms = await sms_sender.sendOne(message['phone'], message['message'])
                                        self.logger.debug(f"Send sms message {key}. Result: {send_sms}")
                                        if ("idMessage" in send_sms):
                                                # if (not already_send):
                                                await cur.execute("update messages set status = 2, sms_id = %s where id = %s", 
                                                            (send_sms['idMessage'], message['id']))
                                                await cur.execute("update sms_kreds set sms_count = sms_count - %s \
                                                            where client_id = %s", 
                                                            (message['count_sms'], client_id))
                                                await con.commit()
                                                await yc.sendResponse(client['token'], message['yc_id'], 4)
                                                self.logger.debug(f"Send sms message {key} success")
                                                send_flag = True
                                case 2 | 3:
                                    if (not send_flag and kreds_sms) or \
                                       (kreds_sms and send_flag and send_level == int(value)):
                                        sms_sender = sms()
                                        send_sms = await sms_sender.sendOne(message['phone'], message['message'])
                                        self.logger.debug(f"Send sms message {key}. Result: {send_sms}")
                                        if ("idMessage" in send_sms):
                                                # if (not already_send):
                                                await cur.execute("update messages set status = 2, sms_id = %s where id = %s", 
                                                            (send_sms['idMessage'], message['id']))
                                                await cur.execute("update sms_kreds set sms_count = sms_count - %s \
                                                            where client_id = %s", 
                                                            (message['count_sms'], client_id))
                                                await con.commit()
                                                await yc.sendResponse(client['token'], message['yc_id'], 4)
                                                self.logger.debug(f"Send sms message {key} sucsess")
                                                send_flag = True
                                    send_level = int(value)
                                case _:
                                    pass
                        case "max":
                            match int(value):
                                case 0:
                                    send_flag = False
                                case 1:
                                    send_level = int(value)
                                    if (kreds_max):
                                        max_instance = max(**{"instance": kreds_max['instance'], "token": kreds_max['token']})
                                        check = await max_instance.CheckMax(message['phone'])
                                        self.logger.debug(f"Exist max {message['phone']}: {check}")
                                        if "error" in check:
                                            if not bool(check['error']):
                                                # Есть max, высылаем сообщение
                                                self.logger.debug(f"Start send MAX")
                                                send_max = await max_instance.SendMessage(check['chat_id'], message['message'])
                                                self.logger.debug(f"Send max res: {send_max}")
                                                if ("idMessage" in send_max):
                                                    await cur.execute("update messages set status = 2, max_id = %s where id = %s", 
                                                                (send_max['idMessage'], message['id']))
                                                    await con.commit()
                                                    await yc.sendResponse(client['token'], message['yc_id'], 1)
                                                    self.logger.debug(f"Send max message {key}. Result: {send_max}")
                                                    send_flag = True
                                                    already_send = True
                                case 2 | 3:
                                    if (not send_flag and kreds_max) or \
                                       (kreds_max and send_flag and send_level == int(value)):
                                        max_instance = max(**{"instance": kreds_max['instance'], "token": kreds_max['token']})
                                        check = await max_instance.CheckMax(message['phone'])
                                        self.logger.debug(f"Exist max {message['phone']}: {check}")
                                        if "error" in check:
                                            if not bool(check['error']):
                                                # Есть max, высылаем сообщение
                                                self.logger.debug(f"Start send MAX")
                                                send_max = await max_instance.SendMessage(check['chat_id'], message['message'])
                                                self.logger.debug(f"Send max res: {send_max}")
                                                if ("idMessage" in send_max):
                                                    await cur.execute("update messages set status = 2, max_id = %s where id = %s", 
                                                                (send_max['idMessage'], message['id']))
                                                    await con.commit()
                                                    await yc.sendResponse(client['token'], message['yc_id'], 1)
                                                    self.logger.debug(f"Send max message {key}. Result: {send_max}")
                                                    send_flag = True
                                                    already_send = True
                                    send_level = int(value)
                                case _:
                                    pass
                # Апдейт статуса на неуспех
                if (not send_flag):
                    await cur.execute("update messages set status = 3, wa_id = %s where id = %s", 
                                ("Unknown_error", message['id']))
                    await con.commit()
                    await yc.sendResponse(client['token'], message['yc_id'], 2)
                    
                # Закрываем сессию и чистим список клиентов для отправки
                self.clients_in_work_main.remove(client_id)
                await cur.close()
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

                    await cur.close()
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
                await cur.close()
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

    async def startMain_pulsar(self):
        self.logger.info(f"Start Main_pulsar thread")

    async def startAdds_pulsar(self):
        self.logger.info(f"Start Adds_pulsar thread")

    async def sortCond(self, array: dict):
        new_array = {}
        for i in range(0, len(array)):
            for key, value in array.items():
                if (int(value) == i):
                    new_array[key] = i
        return new_array


# asyncio.run(sender().start())

if __name__=='__main__':
    config = configparser.ConfigParser()
    config.read("settings.ini")
    loop = asyncio.get_event_loop()
    sender_all = sender()
    if (bool(config['application']['database_workers'])):
        loop.create_task(sender_all.startMain(), name=f"main_sender")
        loop.create_task(sender_all.startAdds(), name=f"adds_sender")

    # Запуск воркеров main для работы с pulsar
    for i in range(int (config['application']['count_pulsar_main_workers'])):
        loop.create_task(sender_all.startMain_pulsar(), name=f"{i}_main_sender_pulsar")

    # Запуск воркеров adds для работы с pulsar
    for i in range(int (config['application']['count_pulsar_adds_workers'])):
        loop.create_task(sender_all.startAdds_pulsar(), name=f"{i}_adds_sender_pulsar")

    loop.run_forever()