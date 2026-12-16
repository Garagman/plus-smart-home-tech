package ru.yandex.practicum.telemetry.collector.service;

import lombok.extern.slf4j.Slf4j;
import org.apache.avro.specific.SpecificRecordBase;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import ru.yandex.practicum.telemetry.collector.mapper.HubEventMapper;
import ru.yandex.practicum.telemetry.collector.mapper.SensorEventMapper;
import ru.yandex.practicum.telemetry.collector.model.hub.HubEvent;
import ru.yandex.practicum.telemetry.collector.model.sensor.SensorEvent;

@Slf4j
@Service
public class CollectorService {

    private final KafkaProducer<String, SpecificRecordBase> producer;
    private final SensorEventMapper sensorEventMapper;
    private final HubEventMapper hubEventMapper;
    private final String sensorsTopic;
    private final String hubsTopic;

    public CollectorService(KafkaProducer<String, SpecificRecordBase> producer,
                            SensorEventMapper sensorEventMapper,
                            HubEventMapper hubEventMapper,
                            @Value("${collector.kafka.topics.sensors}") String sensorsTopic,
                            @Value("${collector.kafka.topics.hubs}") String hubsTopic) {
        this.producer = producer;
        this.sensorEventMapper = sensorEventMapper;
        this.hubEventMapper = hubEventMapper;
        this.sensorsTopic = sensorsTopic;
        this.hubsTopic = hubsTopic;
    }

    public void collectSensorEvent(SensorEvent event) {
        send(sensorsTopic, event.getHubId(), event.getTimestamp().toEpochMilli(), sensorEventMapper.toAvro(event));
    }

    public void collectHubEvent(HubEvent event) {
        send(hubsTopic, event.getHubId(), event.getTimestamp().toEpochMilli(), hubEventMapper.toAvro(event));
    }

    private void send(String topic, String key, long timestamp, SpecificRecordBase value) {
        ProducerRecord<String, SpecificRecordBase> record = new ProducerRecord<>(topic, null, timestamp, key, value);
        producer.send(record, (metadata, exception) -> {
            if (exception != null) {
                log.error("Failed to send event to topic {}", topic, exception);
            } else {
                log.debug("Event sent to topic {} partition {} offset {}", topic, metadata.partition(), metadata.offset());
            }
        });
    }
}