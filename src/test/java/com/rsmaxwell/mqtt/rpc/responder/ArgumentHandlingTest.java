package com.rsmaxwell.mqtt.rpc.responder;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.eclipse.paho.mqttv5.common.MqttMessage;
import org.eclipse.paho.mqttv5.common.packet.MqttProperties;
import org.eclipse.paho.mqttv5.common.packet.UserProperty;
import org.junit.jupiter.api.Test;

import com.rsmaxwell.mqtt.rpc.common.Response;
import com.rsmaxwell.mqtt.rpc.common.Utilities;
import com.rsmaxwell.mqtt.rpc.responder.RequestLoggingTest.Capture;
import com.rsmaxwell.mqtt.rpc.responder.RequestLoggingTest.Line;
import com.rsmaxwell.mqtt.rpc.responder.RequestLoggingTest.RecordingPublisher;

/**
 * 0087-DEF: a request with an explicit null reaches its handler (null distinct from absent), and a
 * bad argument read through Utilities gives 400 with the reason, not 500, without logging values.
 */
class ArgumentHandlingTest {

	private static final String CANARY = "CANARY-value-0087";
	private static final String REPLY_TOPIC = "diaries/rpc/diaries-editor-1/response";

	/** Records what the handler saw. */
	static final class Probe extends RequestHandler {
		Map<String, Object> seen;

		@Override
		public Response handleRequest(Object ctx, Map<String, Object> args, List<UserProperty> userProperties) {
			seen = args;
			return Response.success(1);
		}
	}

	/** Reads one required Long the usual way. */
	static final class NeedsId extends RequestHandler {
		@Override
		public Response handleRequest(Object ctx, Map<String, Object> args, List<UserProperty> userProperties)
				throws Exception {
			return Response.success(Utilities.getLong(args, "id"));
		}
	}

	private final Capture capture = new Capture();
	private final RecordingPublisher publisher;
	private final Probe probe = new Probe();
	private final MessageHandler handler;

	ArgumentHandlingTest() throws Exception {
		publisher = new RecordingPublisher();
		handler = new MessageHandler(capture::logger);
		handler.setPublisherClient(publisher);
		handler.putHandler("probe", probe);
		handler.putHandler("needsId", new NeedsId());
	}

	private void send(String json) throws Exception {
		MqttMessage message = new MqttMessage(json.getBytes(StandardCharsets.UTF_8));
		MqttProperties properties = new MqttProperties();
		properties.setCorrelationData("0087abcd-0000".getBytes(StandardCharsets.UTF_8));
		properties.setResponseTopic(REPLY_TOPIC);
		properties.setUserProperties(new ArrayList<>());
		message.setProperties(properties);
		handler.messageArrived("diaries/rpc/request", message);
	}

	private String replyPayload() {
		return new String(publisher.replies.get(publisher.replies.size() - 1).getPayload(), StandardCharsets.UTF_8);
	}

	private String replyStatus() {
		for (UserProperty p : publisher.replies.get(publisher.replies.size() - 1).getProperties().getUserProperties()) {
			if (p.getKey().equals("status")) {
				return p.getValue();
			}
		}
		return null;
	}

	@Test
	void anExplicitNullReachesTheHandler() throws Exception {
		send("{\"function\":\"probe\",\"args\":{\"imageId\":null,\"id\":7}}");

		assertTrue(probe.seen.containsKey("imageId"));
		assertNull(probe.seen.get("imageId"));
		assertFalse(probe.seen.containsKey("pageId"));
		assertTrue(replyStatus().contains("200"), replyStatus());
	}

	@Test
	void aNullRequiredArgumentGives400WithTheReason() throws Exception {
		send("{\"function\":\"needsId\",\"args\":{\"id\":null}}");

		assertTrue(replyStatus().contains("400"), replyStatus());
		assertEquals("\"null argument 'id'\"", replyPayload());
		List<Line> info = capture.at("info");
		assertEquals(1, info.size(), capture.lines.toString());
		assertTrue(info.get(0).text().contains("RPC needsId client=diaries-editor-1 corr=0087abcd status=400 \"null argument 'id'\""),
				info.get(0).text());
		assertTrue(capture.at("warn").isEmpty() && capture.at("error").isEmpty(), capture.lines.toString());
	}

	@Test
	void aMissingOrWrongTypeArgumentGives400AndNeverLogsTheValue() throws Exception {
		send("{\"function\":\"needsId\",\"args\":{}}");
		assertTrue(replyStatus().contains("400"), replyStatus());
		assertEquals("\"missing argument 'id'\"", replyPayload());

		send("{\"function\":\"needsId\",\"args\":{\"id\":\"" + CANARY + "\"}}");
		assertTrue(replyStatus().contains("400"), replyStatus());
		assertEquals("\"argument 'id' must be a number, not a string\"", replyPayload());

		for (Line line : capture.lines) {
			assertFalse(line.text().contains(CANARY), line.toString());
		}
		assertTrue(capture.at("error").isEmpty(), capture.lines.toString());
	}
}
