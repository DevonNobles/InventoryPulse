import random
import pickle
import os
from string import ascii_letters
from .logging_config import logger


class Event(dict):
    """Represents an inventory event (Delivery, Sale, or Return).

    This class encapsulates inventory events and their associated data,
    including SKU, quantity, and reorder point information.

    Attributes:
        event_type (str): The type of event ('Delivery', 'Sale', or 'Return').
        sku (str): The stock keeping unit identifier.
        quantity (int): The quantity of items involved in the event.
        reorder_point (int): The inventory level that triggers a reorder.
    """

    def __init__(self,
                 event_type,
                 sku,
                 quantity,
                 reorder_point=None,
                 reorder_percent=.1,
                 *args,
                 **kwargs):
        """Initializes an Event instance.

        Args:
            event_type (str): Type of event - must be 'Delivery', 'Sale', or 'Return'.
            sku (str): Stock keeping unit identifier.
            quantity (int): Quantity of items in the event.
            reorder_point (int, optional): Explicit reorder point. If None, calculated
                as quantity * reorder_percent. Defaults to None.
            reorder_percent (float, optional): Percentage of quantity to use for
                calculating reorder point when reorder_point is None. Defaults to 0.1.

        Raises:
            Exception: If event_type is not one of the valid types.
        """
        super().__init__(*args, **kwargs)
        if event_type in {'Delivery', 'Sale', 'Return', 'Latency_Test'}:
            self.event_type = event_type
            self.__setitem__('event_type', event_type)
        else:
            raise Exception(f"Expected event type in ['Delivery', 'Sale', or 'Return']\nreceived:{event_type}")
        self.sku = sku
        self.__setitem__('sku', sku)
        self.quantity = quantity
        self.__setitem__('quantity', quantity)
        if isinstance(reorder_point, int):
            self.reorder_point = reorder_point
            self.__setitem__('reorder_point', reorder_point)
        else:
            reorder_point = int(round(quantity * reorder_percent, 0))
            self.reorder_point = reorder_point
            self.__setitem__('reorder_point', reorder_point)
        logger.info(f'Event created: {event_type}, SKU: {sku}, Qty: {quantity}, Reorder: {reorder_point}')


def sku_generator() -> str:
    """Generate a random SKU (Stock Keeping Unit) identifier.

    Creates a unique product identifier in the format: ABC-0x1a-1234
    where ABC are random letters, 0x1a is a hexadecimal value, and
    1234 are random digits.

    Returns:
        str: A randomly generated SKU in the format XXX-0xNN-NNNN,
            where X is an uppercase letter and N is a digit.

    Example:
        sku_generator()
        'KJP-0X2A-1203'
    """
    letters: str = ''.join([random.choice(ascii_letters) for _ in range(3)])
    hexadecimal: str = ''.join(str(hex(random.randint(0, 50))))
    numbers: str = ''.join([str(random.randint(0, 3)) for _ in range(4)])

    return f'{letters}-{hexadecimal}-{numbers}'.upper()


def initialize_inventory(sku_count:int) -> list[Event]:
    """Creates initial inventory level by simulating supplier deliveries.

    Generates a list of Delivery events to establish starting inventory levels
    for each SKU. Each delivery contains a random quantity between 5000 and
    10000 units.

    Args:
        sku_count (int): The number of SKUs to initialize with inventory.

    Returns:
        list[Event]: A list of Delivery Event objects, one for each SKU.
    """
    logger.info(f"Initializing inventory with {sku_count} SKUs")
    events = []
    for i in range(sku_count):
        events.append(Event('Delivery',
                            sku_generator(),
                            random.randint(5000, 10000)
                            )
                      )
    logger.info(f"Successfully initialized {len(events)} inventory items")
    return events

init_inv = None

def run_event() -> Event:
    """Creates sale or return events from existing inventory SKUs.

     Generates either a Sale or Return event for a random SKU in the established
     initial inventory. Sales subtract inventory while Returns add to inventory.
     Sales are 20 times more likely than Returns.

     Returns:
         Event: A Sale or Return Event object.
     """

    # Retrieve initial inventory events objects from file
    global init_inv
    if init_inv is None:
        file_path = os.path.join(os.path.dirname(__file__), "init_inv.pkl")
        logger.debug(f"Loading initial inventory from {file_path}")
        with open(file_path, 'rb') as file:
            init_inv = pickle.load(file)

    # Create a list and dictionary for each SKU in initial inventory
    sku_reorder_dict = {i['sku']: i['reorder_point'] for i in init_inv}
    sku_list = list(sku_reorder_dict.keys())

    # Create random Sale and return events from existing SKU's
    event_type = random.choices(['Sale', 'Return'], weights=[20,1])[0]

    match event_type:
        case 'Sale':
            sku = random.choice(sku_list)
            return Event(event_type,
                         sku,
                         -random.randint(1,10),
                         reorder_point= sku_reorder_dict[sku])
        case 'Return':
            sku = random.choice(sku_list)
            return Event(event_type,
                         sku,
                         random.randint(1,2),
                         reorder_point= sku_reorder_dict[sku])
        case _:
            raise ValueError(f'Unexpected event type: {event_type}')
