.PHONY: setup-directories

# Crea los directorios que docker-compose.yml monta como volúmenes.
setup-directories:
	sudo mkdir -p ./data/kafka ./data/kafka-logs ./data/zookeeper/data ./data/zookeeper/log \
		./data/grafana ./data/loki/chunks ./data/loki/wal ./data/results \
		./data/processed/raw_events ./data/processed/statistics ./data/processed/suspicious_events \
		./data/spark-checkpoint/raw_events ./data/spark-checkpoint/statistics ./data/spark-checkpoint/suspicious_events
	sudo chown -R 1000:1000 ./data/kafka ./data/kafka-logs
	sudo chown -R 472:472 ./data/grafana
	sudo chmod -R 755 ./data/grafana
	sudo chown -R 10001:10001 ./data/loki
	sudo chmod -R 777 ./data/loki ./data/processed ./data/spark-checkpoint ./data/results
