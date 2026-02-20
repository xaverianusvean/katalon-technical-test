package com.test.kafka

import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.consumer.ConsumerRecords
import org.apache.kafka.clients.consumer.KafkaConsumer
import java.time.Duration
import java.util.Properties
import java.util.Arrays
import com.kms.katalon.core.annotation.Keyword

public class KafkaConsumerHelper {
	@Keyword
	def readMessage(String bootstrapServer, String topicName) {
		Properties props = new Properties()
		props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServer)
		props.put(ConsumerConfig.GROUP_ID_CONFIG, "katalon-group")
		props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringDeserializer")
		props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringDeserializer")
		props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")

		// Inisialisasi Consumer
		KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)
		consumer.subscribe(Arrays.asList(topicName))

		// Polling pesan
		ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(5))

		String result = "No Message Found"
		for (ConsumerRecord<String, String> record : records) {
			println("Pesan diterima: " + record.value())
			result = record.value()
			break
		}

		consumer.close()
		return result
	}
}