import asyncio
import pymysql
import configparser

from loggerNS import init_logger
from wapi import wapi
from yc import yclients

class sender():

    def __init__(self) -> None:
        self.logger = init_logger()
        self.loop = asyncio.get_event_loop()
        config = configparser.ConfigParser()
        config.read("settings.ini")
        self.db = config['database']
        self.timeout_main = int (config['application']['timeout_main'])
        self.timeout_adds = int (config['application']['timeout_adds'])
        self.clients_in_work_main = []
        self.clients_in_work_adds = []

    async def start(self):
        self.logger.info(f"Start sender.py")
        self.loop = asyncio.get_event_loop()
        self.loop.create_task(self.startMain(), name=f"main_sender")

    async def startMain(self):
        self.logger.info(f"Start main sender thread")
        while True:
            try:
                con = pymysql.connect(host=str(self.db['host']), 
                                    port=int(self.db['port']), 
                                    user=str(self.db['login']), 
                                    passwd=str(self.db['pass']), 
                                    db=str(self.db['name']), 
                                    charset='utf8mb4',
                                    cursorclass=pymysql.cursors.DictCursor)
                cur = con.cursor()
                cur.execute("select client_id from messages where status = 0 and client_id in (select client_id from wapi_kreds where status = 1) group by 1")
                clients = cur.fetchall()
                for c in clients:
                    if (c['client_id'] not in self.clients_in_work_main):
                        self.loop.create_task(self.work_main(c['client_id']), name=f"worker_{c['client_id']}")
                        self.clients_in_work_main.append(c['client_id'])
                cur.close()
                con.close()
                await asyncio.sleep(self.timeout_main)
            except Exception as e:
                self.logger.error(f"Exception: {e}")
                try:
                    cur.close()
                    con.close()
                except Exception as e:
                    pass
                await asyncio.sleep(self.timeout_main)

    async def startAdds(self):
        self.logger.info(f"Start adds sender thread")
        while True:
            try:
                con = pymysql.connect(host=str(self.db['host']), 
                                    port=int(self.db['port']), 
                                    user=str(self.db['login']), 
                                    passwd=str(self.db['pass']), 
                                    db=str(self.db['name']), 
                                    charset='utf8mb4',
                                    cursorclass=pymysql.cursors.DictCursor)
                cur = con.cursor()
                cur.execute("select client_id from messages where status = 100 and client_id in (select client_id from wapi_kreds where status = 1) group by 1")
                clients = cur.fetchall()
                for c in clients:
                    if (c['client_id'] not in self.clients_in_work_adds):
                        self.loop.create_task(self.work_adds(c['client_id']), name=f"worker_{c['client_id']}")
                        self.clients_in_work_adds.append(c['client_id'])
                cur.close()
                con.close()
                await asyncio.sleep(self.timeout_adds)
            except Exception as e:
                self.logger.error(f"Exception: {e}")
                try:
                    cur.close()
                    con.close()
                except Exception as e:
                    pass
                await asyncio.sleep(self.timeout_adds)

    async def work_main(self, client_id):
        while True:
            try:
                # Тут ведем обработку сообщений - отправка!!!
                yc = yclients()
                self.logger.info(f"[main] work with client {client_id}")
                con = pymysql.connect(host=str(self.db['host']), 
                                    port=int(self.db['port']), 
                                    user=str(self.db['login']), 
                                    passwd=str(self.db['pass']), 
                                    db=str(self.db['name']), 
                                    charset='utf8mb4',
                                    cursorclass=pymysql.cursors.DictCursor)
                cur = con.cursor()

                cur.execute("select * from clients where id = %s and unix_timestamp(now()) < timeto", 
                            (client_id))
                client = cur.fetchone()
                cur.execute("select * from messages where status = 0 and client_id = %s limit 1",
                            (client_id))
                message = cur.fetchone()
                cur.execute("select * from wapi_kreds where client_id = %s and status = 1", 
                            (client_id))
                kreds = cur.fetchone()

                if (not client):
                    # Отправка в YC, что абонента либо нет, лиюо заблочен
                    cur.execute("select * from clients where id = %s", 
                            (client_id))
                    client = cur.fetchone()
                    if (len(client) > 0):
                        self.logger.error(f"Client in block")
                        await yc.sendResponse(client['token'], message['yc_id'], 52)
                    else:
                        self.logger.error(f"Not exist client. Ignore")

                    cur.close()
                    con.close()
                    self.clients_in_work_main.remove(client_id)
                    break

                if (not kreds):
                    # Отправка в YC, что нет возможности доставить
                    self.logger.error(f"Not exist whatsapp kreds or whatsap in qr state")
                    await yc.sendResponse(client['token'], message['yc_id'], 16)

                    cur.close()
                    con.close()
                    self.clients_in_work_main.remove(client_id)
                    break

                # Сама отправка
                wap = wapi(**{"instance": kreds['instance'], "token": kreds['token']})
                check = await wap.CheckWhatsapp(message['phone'])
                if "existsWhatsapp" in check:
                    if (check['existsWhatsapp']):
                        # Есть whatsap, высылаем сообщение
                        send = await wap.SendMessage(f"{message['phone']}@c.us", message['message'])
                        if "idMessage" in send:
                            cur.execute("update messages set status = 1, wa_id = %s where id = %s", 
                                        (send['idMessage'], message['id']))
                            con.commit()
                            # Отправка статуса в YC
                            await yc.sendResponse(client['token'], message['yc_id'], 8)
                        if "status" in send:
                            cur.execute("update messages set status = 3, reason = %s where id = %s", 
                                        (send['msg'], message['id']))
                            con.commit()
                            # Отправка статуса в YC
                            await yc.sendResponse(client['token'], message['yc_id'], 2)
                    else:
                        # Нет whatsap, отправляем в YC ответ
                        cur.execute("update messages set status = 3, reason = %s where id = %s", 
                                    ("Unknown error", message['id']))
                        con.commit()
                        await yc.sendResponse(client['token'], message['yc_id'], 2)
                        break
                else:
                    # Неизвестная ошибка, отправляем в YC ответ
                    cur.execute("update messages set status = 3, reason = %s where id = %s", 
                                ("Unknown error", message['id']))
                    con.commit()
                    await yc.sendResponse(client['token'], message['yc_id'], 2)
                    break

                # Закрываем сессию и чистим список клиентов для отправки
                self.clients_in_work_main.remove(client_id)
                cur.close()
                con.close()
                self.logger.info(f"[main] end work with client {client_id}")
                break
            except Exception as e:
                self.logger.error(f"Exception: {e}")
                try:
                    self.clients_in_work_main.remove(client_id)
                    cur.close()
                    con.close()
                except Exception as e:
                    pass
                break

    async def work_adds(self, client_id):
        while True:
            try:
                # Тут ведем обработку сообщений - отправка!!!
                yc = yclients()
                self.logger.info(f"[adds] work with client {client_id}")
                con = pymysql.connect(host=str(self.db['host']), 
                                    port=int(self.db['port']), 
                                    user=str(self.db['login']), 
                                    passwd=str(self.db['pass']), 
                                    db=str(self.db['name']), 
                                    charset='utf8mb4',
                                    cursorclass=pymysql.cursors.DictCursor)
                cur = con.cursor()

                cur.execute("select * from clients where id = %s and unix_timestamp(now()) < timeto", 
                            (client_id))
                client = cur.fetchone()
                cur.execute("select * from messages where status = 100 and client_id = %s limit 1",
                            (client_id))
                message = cur.fetchone()
                cur.execute("select * from wapi_kreds where client_id = %s and status = 1", 
                            (client_id))
                kreds = cur.fetchone()

                if (len(client) == 0):
                    # Отправка в YC, что абонента либо нет, лиюо заблочен
                    cur.execute("select * from clients where id = %s", 
                            (client_id))
                    client = cur.fetchone()
                    if (len(client) > 0):
                        self.logger.error(f"Client in block")
                        await yc.sendResponse(client['token'], message['yc_id'], 52)
                    else:
                        self.logger.error(f"Not exist client. Ignore")

                    cur.close()
                    con.close()
                    self.clients_in_work_adds.remove(client_id)
                    break

                if (len(kreds) == 0):
                    # Отправка в YC, что нет возможности доставить
                    self.logger.error(f"Not exist whatsapp kreds or whatsap in qr state")
                    await yc.sendResponse(client['token'], message['yc_id'], 16)

                    cur.close()
                    con.close()
                    self.clients_in_work_adds.remove(client_id)
                    break

                # Сама отправка
                wap = wapi(**{"instance": kreds['instance'], "token": kreds['token']})
                check = await wap.CheckWhatsapp(message['phone'])
                if "existsWhatsapp" in check:
                    if (check['existsWhatsapp']):
                        # Есть whatsap, высылаем сообщение
                        send = await wap.SendMessage(f"{message['phone']}@c.us", message['message'])
                        if "idMessage" in send:
                            cur.execute("update messages set status = 1, wa_id = %s where id = %s", 
                                        (send['idMessage'], message['id']))
                            con.commit()
                            # Отправка статуса в YC
                            await yc.sendResponse(client['token'], message['yc_id'], 8)
                        if "status" in send:
                            cur.execute("update messages set status = 3, reason = %s where id = %s", 
                                        (send['msg'], message['id']))
                            con.commit()
                            # Отправка статуса в YC
                            await yc.sendResponse(client['token'], message['yc_id'], 2)
                    else:
                        # Нет whatsap, отправляем в YC ответ
                        cur.execute("update messages set status = 3, reason = %s where id = %s", 
                                    ("Unknown error", message['id']))
                        con.commit()
                        await yc.sendResponse(client['token'], message['yc_id'], 2)
                        break
                else:
                    # Неизвестная ошибка, отправляем в YC ответ
                    cur.execute("update messages set status = 3, reason = %s where id = %s", 
                                ("Unknown error", message['id']))
                    con.commit()
                    await yc.sendResponse(client['token'], message['yc_id'], 2)
                    break

                # Закрываем сессию и чистим список клиентов для отправки
                self.clients_in_work_main.remove(client_id)
                cur.close()
                con.close()
                self.logger.info(f"[adds] end work with client {client_id}")

                self.clients_in_work_adds.remove(client_id)
                break
            except Exception as e:
                self.logger.error(f"Exception: {e}")
                try:
                    self.clients_in_work_adds.remove(client_id)
                    cur.close()
                    con.close()
                except Exception as e:
                    pass
                break



# asyncio.run(sender().start())

if __name__=='__main__':
    loop = asyncio.get_event_loop()
    sender = sender()
    loop.create_task(sender.startMain(), name=f"main_sender")
    loop.create_task(sender.startAdds(), name=f"adds_sender")
    loop.run_forever()