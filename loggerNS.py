import logging



def init_logger():
    logger = logging.getLogger('multi_input')
    logger.setLevel(logging.DEBUG)
    logger_format = "%(asctime)s %(levelname)-8.8s [%(funcName)24s():%(lineno)-3s] %(message)s"
    formatter = logging.Formatter(logger_format)
    handler = logging.FileHandler('logs/izzi.log')
    handler.setFormatter(formatter)
    logger.addHandler(handler)
    return logger