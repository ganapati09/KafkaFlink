from pyflink.common.typeinfo import Types
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.functions import KeyedProcessFunction, RuntimeContext
from pyflink.datastream.state import ValueStateDescriptor

class TimeDifferentiator:
    def __init__(self, last_txn_timestamp):
        self.last_txn_timestamp = last_txn_timestamp

    def TimeCalc(self, timestamp, account_id):
        last_transaction_time = self.last_txn_timestamp.value()

        if (last_transaction_time is not None
                and timestamp - last_transaction_time <= 60):
            yield f"Alert for consecutive transactions{{id={account_id}}}"

        self.last_txn_timestamp.update(timestamp)

class AmountDifferentiator:
    def __init__(self, flag_state):
        self.flag_state = flag_state
        self.SMALL_AMOUNT = 1.00
        self.LARGE_AMOUNT = 500.00

    def AmountCalc(self, amount, account_id):
        
        last_transaction_was_small = self.flag_state.value()
        if last_transaction_was_small is not None:
            if amount > self.LARGE_AMOUNT:
                yield f"Alert for variable transaction amount{{id={account_id}}}"
            self.flag_state.clear()
        if amount < self.SMALL_AMOUNT:
            self.flag_state.update(True)


class FraudDetector(KeyedProcessFunction):
    def __init__(self):
        self.flag_state = None

    def open(self, runtime_context: RuntimeContext):
        descriptor = ValueStateDescriptor("flag", Types.BOOLEAN())
        self.flag_state = runtime_context.get_state(descriptor)
        self.last_txn_timestamp = runtime_context.get_state(
            ValueStateDescriptor('last_timestamp', Types.INT())
        )

    def process_element(self, transaction, ctx: 'KeyedProcessFunction.Context'):
        # transaction is a tuple: (account_id, timestamp, amount)
        account_id = transaction[0]
        timestamp = transaction[1]
        amount = transaction[2]


        tt = TimeDifferentiator(self.last_txn_timestamp)
        yield from tt.TimeCalc(timestamp, account_id)

        aa = AmountDifferentiator(self.flag_state)
        yield from aa.AmountCalc(amount, account_id)


def fraud_detection():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)

    # Sample transaction data: (account_id, timestamp, amount)
    transactions_data = [
        (1, 1000, 188.23),
        (2, 1001, 0.50),    # Small transaction
        (2, 1002, 600.00),  # Large transaction - ALERT!
        (3, 1003, 42.00),
        (1, 1004, 0.89),    # Small transaction
        (1, 1005, 300.00),  # Not large enough - no alert
        (4, 1006, 0.10),    # Small transaction
        (4, 1007, 520.00),  # Large transaction - ALERT!
        (3, 1008, 0.75),    # Small transaction
        (3, 1009, 800.00),  # Large transaction - ALERT!
    ]

    transactions = env.from_collection(
        transactions_data,
        type_info=Types.TUPLE([Types.LONG(), Types.LONG(), Types.DOUBLE()])
    )

    alerts = transactions \
        .key_by(lambda t: t[0]) \
        .process(FraudDetector())

    alerts.print()

    env.execute("Fraud Detection")


if __name__ == '__main__':
    fraud_detection()