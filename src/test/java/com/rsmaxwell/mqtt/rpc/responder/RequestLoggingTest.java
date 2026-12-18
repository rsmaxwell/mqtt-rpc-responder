package com.rsmaxwell.mqtt.rpc.responder;

import static org.junit.jupiter.api.Assertions.*;

import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import org.eclipse.paho.mqttv5.client.IMqttToken;
import org.eclipse.paho.mqttv5.client.MqttAsyncClient;
import org.eclipse.paho.mqttv5.client.persist.MemoryPersistence;
import org.eclipse.paho.mqttv5.common.MqttException;
import org.eclipse.paho.mqttv5.common.MqttMessage;
import org.eclipse.paho.mqttv5.common.packet.MqttProperties;
import org.eclipse.paho.mqttv5.common.packet.UserProperty;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;

import com.rsmaxwell.mqtt.rpc.common.Response;
import com.rsmaxwell.mqtt.rpc.common.Status;

/**
 * 0082-DEF: requests and replies carry passwords and tokens; none may reach a log line, at any
 * level. Each request leaves one summary line, in its handler's log group if it has one.
 */
class RequestLoggingTest {

	private static final String CANARY_PASSWORD = "CANARY-pw-0082";
	private static final String CANARY_TOKEN = "CANARY-token-0082";
	private static final String REPLY_TOPIC = "diaries/rpc/diaries-editor-1797535093460/response";
	private static final String CORRELATION = "68f2945f-fa83-4be9-80f4-2c46c3b2d67d";

	/** One captured log call: logger name, level and the rendered text with all arguments. */
	record Line(String logger, String level, String text) {
	}

	/** Captures every call on every logger, with every level enabled. */
	static final class Capture {
		final List<Line> lines = Collections.synchronizedList(new ArrayList<>());

		Logger logger(String name) {
			return (Logger) Proxy.newProxyInstance(Logger.class.getClassLoader(), new Class<?>[] { Logger.class },
					(proxy, method, args) -> {
						String m = method.getName();
						if (m.startsWith("is") && m.endsWith("Enabled")) {
							return true;
						}
						if (m.equals("getName")) {
							return name;
						}
						if (m.equals("trace") || m.equals("debug") || m.equals("info") || m.equals("warn")
								|| m.equals("error")) {
							lines.add(new Line(name, m, render(args)));
							return null;
						}
						if (method.getReturnType() == boolean.class) {
							return false;
						}
						return null;
					});
		}

		private static String render(Object[] args) {
			StringBuilder text = new StringBuilder();
			if (args != null) {
				for (Object a : args) {
					if (a instanceof Object[] array) {
						for (Object b : array) {
							text.append(' ').append(b);
						}
					} else {
						text.append(' ').append(a);
					}
				}
			}
			return text.toString();
		}

		List<Line> at(String level) {
			return lines.stream().filter(l -> l.level().equals(level)).toList();
		}

		void assertNoneContain(String secret) {
			for (Line line : lines) {
				assertFalse(line.text().contains(secret), "log line leaks a secret: " + line);
			}
		}
	}

	/** A publisher that records replies instead of sending them. */
	static final class RecordingPublisher extends MqttAsyncClient {
		final List<MqttMessage> replies = new ArrayList<>();

		RecordingPublisher() throws MqttException {
			super("tcp://localhost:1883", "recording-publisher", new MemoryPersistence());
		}

		@Override
		public IMqttToken publish(String topic, MqttMessage message) {
			replies.add(message);
			return (IMqttToken) Proxy.newProxyInstance(IMqttToken.class.getClassLoader(),
					new Class<?>[] { IMqttToken.class }, (p, m, a) -> m.getReturnType() == boolean.class ? true : null);
		}
	}

	static final class SigninHandler extends RequestHandler {
		@Override
		public Response handleRequest(Object ctx, Map<String, Object> args, List<UserProperty> userProperties) {
			return Response.success(Map.of("accessToken", CANARY_TOKEN, "refreshToken", CANARY_TOKEN, "userId", 5));
		}
	}

	static class HealthHandler extends RequestHandler {
		@Override
		public Response handleRequest(Object ctx, Map<String, Object> args, List<UserProperty> userProperties) {
			return Response.success(Map.of("status", "UP"));
		}

		@Override
		public String getLogGroup() {
			return HEALTH_CHECK_GROUP;
		}
	}

	static final class FailingHandler extends RequestHandler {
		@Override
		public Response handleRequest(Object ctx, Map<String, Object> args, List<UserProperty> userProperties) {
			return Response.status(Status.INTERNAL_ERROR, "database\nfailed " + "x".repeat(300));
		}
	}

	private final Capture capture = new Capture();

	private MessageHandler handler(RecordingPublisher publisher) {
		MessageHandler handler = new MessageHandler(capture::logger);
		handler.setPublisherClient(publisher);
		handler.putHandler("signin", new SigninHandler());
		handler.putHandler("health", new HealthHandler());
		handler.putHandler("failing", new FailingHandler());
		return handler;
	}

	private static MqttMessage request(String json) {
		MqttMessage message = new MqttMessage(json.getBytes(StandardCharsets.UTF_8));
		MqttProperties properties = new MqttProperties();
		properties.setCorrelationData(CORRELATION.getBytes(StandardCharsets.UTF_8));
		properties.setResponseTopic(REPLY_TOPIC);
		List<UserProperty> userProperties = new ArrayList<>();
		userProperties.add(new UserProperty("accessToken", CANARY_TOKEN));
		properties.setUserProperties(userProperties);
		message.setProperties(properties);
		return message;
	}

	private static final String SIGNIN = "{\"function\":\"signin\",\"args\":{\"username\":\"u\",\"password\":\""
			+ CANARY_PASSWORD + "\",\"sessionId\":\"s\"}}";

	@Test
	void signinLeavesOneSummaryAndNoSecretsAtAnyLevel() throws Exception {
		RecordingPublisher publisher = new RecordingPublisher();
		handler(publisher).messageArrived("diaries/rpc/request", request(SIGNIN));

		assertEquals(1, publisher.replies.size(), "the reply is still sent");
		assertTrue(new String(publisher.replies.get(0).getPayload(), StandardCharsets.UTF_8).contains(CANARY_TOKEN),
				"the reply itself still carries the tokens");

		capture.assertNoneContain(CANARY_PASSWORD);
		capture.assertNoneContain(CANARY_TOKEN);

		List<Line> info = capture.at("info");
		assertEquals(1, info.size(), capture.lines.toString());
		String summary = info.get(0).text();
		assertEquals("com.rsmaxwell.mqtt.rpc.responder.MessageHandler", info.get(0).logger());
		assertTrue(summary.contains("RPC signin client=diaries-editor-1797535093460 corr=68f2945f status=200 in="),
				summary);
		assertTrue(summary.matches(".* out=\\d+B \\d+ms"), summary);
	}

	@Test
	void debugShowsArgumentNamesButNotValues() throws Exception {
		handler(new RecordingPublisher()).messageArrived("diaries/rpc/request", request(SIGNIN));
		List<Line> debug = capture.at("debug");
		assertTrue(debug.stream().anyMatch(l -> l.text().contains("RPC signin corr=68f2945f args=[password, sessionId, username]")),
				debug.toString());
		capture.assertNoneContain(CANARY_PASSWORD);
	}

	@Test
	void anUndecodableRequestGetsAFixedReasonWithoutParserText() throws Exception {
		RecordingPublisher publisher = new RecordingPublisher();
		String broken = "{\"function\":\"signin\",\"args\":{\"password\":" + CANARY_PASSWORD + "}}";
		handler(publisher).messageArrived("diaries/rpc/request", request(broken));

		String reply = new String(publisher.replies.get(0).getPayload(), StandardCharsets.UTF_8);
		assertFalse(reply.contains(CANARY_PASSWORD), reply);
		assertTrue(reply.contains(MessageHandler.UNDECODABLE_REQUEST), reply);
		capture.assertNoneContain(CANARY_PASSWORD);
		assertTrue(capture.at("info").get(0).text().contains("RPC ? client=diaries-editor-1797535093460"));
		assertTrue(capture.at("info").get(0).text().contains("status=400 \"" + MessageHandler.UNDECODABLE_REQUEST + "\""));
	}

	@Test
	void healthChecksLogToTheirOwnGroupLogger() throws Exception {
		handler(new RecordingPublisher()).messageArrived("diaries/rpc/request",
				request("{\"function\":\"health\",\"args\":{}}"));
		List<Line> info = capture.at("info");
		assertEquals(1, info.size());
		assertEquals(MessageHandler.GROUP_LOGGER_PREFIX + RequestHandler.HEALTH_CHECK_GROUP, info.get(0).logger());
		assertEquals("com.rsmaxwell.mqtt.rpc.responder.group.healthCheck", info.get(0).logger());
		assertTrue(capture.lines.stream()
				.noneMatch(l -> l.logger().equals("com.rsmaxwell.mqtt.rpc.responder.MessageHandler")
						&& l.text().contains("RPC health")),
				"nothing about the health check goes to the usual logger");
	}

	@Test
	void serverErrorsAreWarningsWithAShortenedSingleLineReason() throws Exception {
		handler(new RecordingPublisher()).messageArrived("diaries/rpc/request",
				request("{\"function\":\"failing\",\"args\":{}}"));
		List<Line> warn = capture.at("warn");
		assertEquals(1, warn.size(), capture.lines.toString());
		String line = warn.get(0).text();
		assertTrue(line.contains("status=500 \"database failed xxx"), line);
		assertFalse(line.contains("\n"), line);
		assertTrue(line.contains("...\""), "reason shortened: " + line);
		assertTrue(MessageHandler.sanitiseReason("x".repeat(500)).length() <= MessageHandler.MAX_REASON_LENGTH + 3);
	}

	@Test
	void unknownFunctionNamesCannotInjectIntoTheLog() throws Exception {
		handler(new RecordingPublisher()).messageArrived("diaries/rpc/request",
				request("{\"function\":\"x\\nFAKE LINE\",\"args\":{}}"));
		for (Line line : capture.lines) {
			assertFalse(line.text().contains("\n"), line.toString());
		}
		assertTrue(capture.at("info").get(0).text().startsWith(" RPC ? "), capture.at("info").toString());
	}

	@Test
	void aBadLogGroupIsRejectedWhenTheHandlerIsRegistered() {
		MessageHandler handler = new MessageHandler(capture::logger);
		RequestHandler bad = new HealthHandler() {
			@Override
			public String getLogGroup() {
				return "health check";
			}
		};
		assertThrows(IllegalArgumentException.class, () -> handler.putHandler("bad", bad));
	}

	@Test
	void summaryFieldsAreOnlyPlainValues() {
		assertEquals("diaries-editor-1", MessageHandler.clientOf("diaries/rpc/diaries-editor-1/response"));
		assertEquals("abc", MessageHandler.clientOf("replies/abc"));
		assertEquals("?", MessageHandler.clientOf("diaries/rpc/bad client/response"));
		assertEquals("?", MessageHandler.clientOf(null));
		assertEquals("68f2945f", MessageHandler.correlationOf(CORRELATION.getBytes(StandardCharsets.UTF_8)));
		assertEquals("?", MessageHandler.correlationOf("a b".getBytes(StandardCharsets.UTF_8)));
		assertEquals("?", MessageHandler.correlationOf(null));
		assertEquals("signin", MessageHandler.safeFunction("signin"));
		assertEquals("?", MessageHandler.safeFunction("sign in"));
		assertEquals("?", MessageHandler.safeFunction(null));
	}
}
