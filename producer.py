import json
import pika
import numpy as np
import time

class Producer:
    def __init__(self, rabbitmq_host, model_file, num_scenarios=100):
        self.connection = pika.BlockingConnection(
            pika.ConnectionParameters(host=rabbitmq_host)
        )
        self.channel = self.connection.channel()
        self.model_file = model_file
        self.num_scenarios = num_scenarios
        self.model = None

        # Declarar colas
        self.channel.queue_declare(queue='model_queue', durable=True)
        self.channel.queue_declare(queue='scenario_queue', durable=True)

    def load_model(self):
        with open(self.model_file, 'r') as f:
            self.model = json.load(f)
        # Publicar el modelo
        self.channel.basic_publish(
            exchange='',
            routing_key='model_queue',
            body=json.dumps(self.model),
            properties=pika.BasicProperties(delivery_mode=2)
        )
        print(f"[Producer] Modelo publicado: {self.model_file}")

    def generate_scenarios(self):
        variables = self.model['variables']
        scenarios = []
        for _ in range(self.num_scenarios):
            scenario = {}
            for var, spec in variables.items():
                if spec['distribution'] == 'uniform':
                    scenario[var] = np.random.uniform(*spec['params'])
                elif spec['distribution'] == 'normal':
                    scenario[var] = np.random.normal(*spec['params'])
            scenarios.append(scenario)
        return scenarios

    def publish_scenarios(self):
        scenarios = self.generate_scenarios()
        for scenario in scenarios:
            self.channel.basic_publish(
                exchange='',
                routing_key='scenario_queue',
                body=json.dumps(scenario),
                properties=pika.BasicProperties(delivery_mode=2)
            )
        print(f"[Producer] {len(scenarios)} escenarios publicados")

    def run(self):
        self.load_model()
        self.publish_scenarios()
        self.connection.close()


if __name__ == "__main__":
    producer = Producer(rabbitmq_host='localhost', model_file='model.json', num_scenarios=200)
    producer.run()
