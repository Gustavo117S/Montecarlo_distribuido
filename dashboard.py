import pika
import json
import matplotlib.pyplot as plt
from matplotlib.animation import FuncAnimation

plt.ion()  # modo interactivo

class Dashboard:
    def __init__(self, rabbitmq_host):
        self.results = []
        self.consumer_counts = {}
        self.connection = pika.BlockingConnection(
            pika.ConnectionParameters(host=rabbitmq_host)
        )
        self.channel = self.connection.channel()
        self.channel.queue_declare(queue='results_queue', durable=True)

        self.fig, self.ax = plt.subplots()
        self.ax.set_title("Simulación Montecarlo Distribuida")
        self.ax.set_xlabel("Valor")
        self.ax.set_ylabel("Frecuencia")

    def update(self, frame):
        method_frame, header_frame, body = self.channel.basic_get('results_queue')
        if body:
            data = json.loads(body)
            consumer_id = data.get("consumer_id")
            result = data.get("result")
            self.results.append(result)
            self.consumer_counts[consumer_id] = self.consumer_counts.get(consumer_id, 0) + 1
            self.channel.basic_ack(delivery_tag=method_frame.delivery_tag)

        self.ax.cla()
        if self.results:
            self.ax.hist(self.results, bins=20, color='skyblue')
            self.ax.set_title(f"Montecarlo - {len(self.results)} resultados")
            self.ax.set_xlabel("Valor")
            self.ax.set_ylabel("Frecuencia")
            stats_text = "\n".join([f"C{cid}: {cnt}" for cid, cnt in self.consumer_counts.items()])
            self.ax.text(0.95, 0.95, stats_text, transform=self.ax.transAxes,
                         verticalalignment='top', horizontalalignment='right',
                         bbox=dict(facecolor='white', alpha=0.5))

    def run(self):
        # Guardamos la animación en una variable global para que no se elimine
        self.ani = FuncAnimation(self.fig, self.update, interval=1000, save_count=100)
        plt.show(block=True)  # bloquea hasta cerrar la ventana
        self.channel.close()
        return self.ani  # retorna la animación para mantener referencia


if __name__ == "__main__":
    dashboard = Dashboard(rabbitmq_host='localhost')
    ani = dashboard.run()  # guardamos referencia para evitar warnings
