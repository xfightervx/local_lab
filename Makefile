.PHONY: clean up sampling ingest transform kill topic

up:
	docker compose up -d

clean_open:
	docker compose up -d --build


down:
	docker compose down

clean:
	docker compose down
	rm -rf pg_data/

sampling:
	docker compose exec -w /opt/spark/work-dir spark-master \
	/opt/spark/bin/spark-submit sample_data/sampling.py

topic:
	docker compose exec broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists \
    --topic rides_raw --partitions 1 --replication-factor 1

ingest: topic
	docker compose exec -T -w /opt/spark/work-dir spark-master \
	/opt/spark/bin/spark-submit streaming/app/streaming_job.py\
	& sleep 30\
	&& uv run python -m kafka_app.producer.producer

transform:
	docker compose exec -w /opt/spark/work-dir spark-master \
	/opt/spark/bin/spark-submit transformation/batch_transform.py

kill:
	docker compose exec spark-master pkill -f streaming_job.py \
	|| echo "streaming job is not running"
