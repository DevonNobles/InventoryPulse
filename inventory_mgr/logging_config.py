import logging
import os
from logging.handlers import RotatingFileHandler

KB = 1024
MB = 1024 * KB

# Ensure logs directory exists
os.makedirs('logs', exist_ok=True)

logger = logging.getLogger(__name__)
level = logging.DEBUG
logger.setLevel(level)

# Create FileHandler
file_handler = RotatingFileHandler('logs/inventory.log',
                                           maxBytes=2*MB,
                                           backupCount=8,
                                           mode='a')
file_handler.setLevel(level)

# Create formatter
formatter = logging.Formatter('%(asctime)s - %(process)d - %(filename)s - %(lineno)d - %(levelname)s - %(message)s')
file_handler.setFormatter(formatter)

# Add to logger
logger.addHandler(file_handler)