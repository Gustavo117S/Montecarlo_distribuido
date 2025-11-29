import json
import pika
import time

class Consumer:
    def __init__(self, rabbitmq_host, consumer_id=1):
        self.connection = pika.BlockingConnection(
            pika.ConnectionParameters(host=rabbitmq_host)
        )
        self.channel = self.connection.channel()
        self.consumer_id = consumer_id

        # Declarar colas
        self.channel.queue_declare(queue='model_queue', durable=True)
        self.channel.queue_declare(queue='scenario_queue', durable=True)
        self.channel.queue_declare(queue='results_queue', durable=True)

        self.model = None
        self.function = None

    def load_model(self):
        method_frame, header_frame, body = self.channel.basic_get('model_queue')
        if body:
            self.model = json.loads(body)
            self.function = eval(self.model['function'])
            print(f"[Consumer {self.consumer_id}] Modelo cargado")

    def process_scenario(self, ch, method, properties, body):
        scenario = json.loads(body)
        try:
            result = self.function(**scenario)
        except Exception as e:
            result = str(e)
        self.channel.basic_publish(
            exchange='',
            routing_key='results_queue',
            body=json.dumps({
                "consumer_id": self.consumer_id,
                "scenario": scenario,
                "result": result
            }),
            properties=pika.BasicProperties(delivery_mode=2)
        )
        ch.basic_ack(delivery_tag=method.delivery_tag)

    def run(self):
        self.load_model()
        self.channel.basic_qos(prefetch_count=1)
        self.channel.basic_consume(
            queue='scenario_queue',
            on_message_callback=self.process_scenario
        )
        print(f"[Consumer {self.consumer_id}] Esperando escenarios...")
        self.channel.start_consuming()


if __name__ == "__main__":
    consumer = Consumer(rabbitmq_host='localhost', consumer_id=1)
    consumer.run()
