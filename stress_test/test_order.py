import socket
import time
import simplefix
import random
from datetime import datetime

HOST = "127.0.0.1"
PORT = 9876

TOTAL_ORDERS = 20
DELAY = 0.2

symbols = [b"AAPL", b"GOOG", b"MSFT", b"IBM", b"AMZN"]
sides = [b"1", b"2"]  # 1 = BUY, 2 = SELL


def timestamp():
    return datetime.utcnow().strftime("%Y%m%d-%H:%M:%S.%f")[:-3].encode()


def create_message(msg_type, seq_num):
    msg = simplefix.FixMessage()
    msg.append_pair(8, b"FIX.4.4")
    msg.append_pair(35, msg_type)
    msg.append_pair(34, seq_num)
    msg.append_pair(49, b"MINIFIX_CLIENT")
    msg.append_pair(56, b"EXEC_SERVER")
    msg.append_pair(52, timestamp())
    return msg


sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)

print(f"Connecting to {HOST}:{PORT}...")

try:
    sock.connect((HOST, PORT))
    print("Connected!")

    # -------------------------
    # LOGON
    # -------------------------
    logon = create_message(b"A", 1)
    logon.append_pair(98, b"0")
    logon.append_pair(108, b"30")
    logon.append_pair(141, b"Y")

    sock.sendall(logon.encode())

    time.sleep(1)

    # -------------------------
    # SEND ORDERS
    # -------------------------

    seq_num = 2

    for i in range(TOTAL_ORDERS):

        order = create_message(b"D", seq_num)

        cl_ord_id = str(10000000 + i).encode()
        symbol = random.choice(symbols)
        side = random.choice(sides)

        quantity = random.choice([10, 25, 50, 100, 200])
        price = random.randint(50, 150)

        order.append_pair(11, cl_ord_id)
        order.append_pair(21, b"1")
        order.append_pair(55, symbol)
        order.append_pair(54, side)
        order.append_pair(60, timestamp())
        order.append_pair(40, b"2")
        order.append_pair(44, str(price).encode())
        order.append_pair(38, str(quantity).encode())

        print(
            f"Order {i + 1}: "
            f"{'BUY' if side == b'1' else 'SELL'} "
            f"{symbol.decode()} "
            f"{quantity} @ {price}"
        )

        sock.sendall(order.encode())

        seq_num += 1

        time.sleep(DELAY)

    print("\nAll orders sent.")

    # -------------------------
    # LOGOUT
    # -------------------------

    logout = create_message(b"5", seq_num)
    sock.sendall(logout.encode())

    time.sleep(1)

finally:
    sock.close()

print("Connection closed.")