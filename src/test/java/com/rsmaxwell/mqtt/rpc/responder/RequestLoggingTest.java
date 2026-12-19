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
import com.rsmaxwell.mqtt.rpc.exceptions.RpcStatusException;

/**
 * 0082-DEF: requests and replies carry passwords and tokens; none may reach a log line, at any
 * level. Each request leaves one summary line, in its handler's log group if it has one.
 */
class RequestLoggingTest {

	private static final String CANARY_PASSWORD = "CANARY-pw-0082";
	private static final String CANARY_TOKEN = "CANARY-token-0082";
	private static final String REPLY_TOPIC = "diaries/rpc/diaries-editor-1797535093460/response";
	private static final String CORRELATION = "68f2945f-fa83-4be9-80f4-2c46c3b2d67d";
	private static final String EXCEPTION_TEXT = "jdbc failed near SELECT secret-0088";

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
			return Response.refusal(Status.INTERNAL_ERROR, "databaseFailed", "database\nfailed " + "x".repeat(300));
		}
	}

	static final class ThrowingHandler extends RequestHandler {
		@Override
		public Response handleRequest(Object ctx, Map<String, Object> args, List<UserProperty> userProperties) {
			throw new IllegalStateException(EXCEPTION_TEXT);
		}
	}

	static final class RefusingHandler extends RequestHandler {
		@Override
		public Response handleRequest(Object ctx, Map<String, Object> args, List<UserProperty> userProperties) {
			throw RpcStatusException.conflict("fragmentChanged", 42);
		}
	}

	static final class UnexpectedHandler extends RequestHandler {
		@Override
		public Response handleRequest(Object ctx, Map<String, Object> args, List<UserProperty> userProperties) {
			throw RpcStatusException.unexpected(new IllegalStateException(EXCEPTION_TEXT));
		}
	}

	private final Capture capture = new Capture();

	private MessageHandler handler(RecordingPublisher publisher) {
		MessageHandler handler = new MessageHandler(capture::logger);
		handler.setPublisherClient(publisher);
		handler.putHandler("signin", new SigninHandler());
		handler.putHandler("health", new HealthHandler());
		handler.putHandler("failing", new FailingHandler());
		handler.putHandler("throwing", new ThrowingHandler());
		handler.putHandler("refusing", new RefusingHandler());
		handler.putHandler("unexpected", new UnexpectedHandler());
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
		assertEquals("{\"code\":400,\"reason\":\"requestUndecodable\",\"inserts\":[]}", statusOf(publisher));
		capture.assertNoneContain(CANARY_PASSWORD);
		assertTrue(capture.at("info").get(0).text().contains("RPC ? client=diaries-editor-1797535093460"));
		assertTrue(capture.at("info").get(0).text().contains("status=400 requestUndecodable in="),
				capture.at("info").toString());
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
		assertTrue(line.contains("status=500 databaseFailed [database failed xxx"), line);
		assertFalse(line.contains("\n"), line);
		assertTrue(line.contains("...]"), "value shortened: " + line);
		assertTrue(MessageHandler.sanitiseValue("x".repeat(500)).length() <= MessageHandler.MAX_VALUE_LENGTH + 3);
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

	private static String statusOf(RecordingPublisher publisher) {
		for (UserProperty p : publisher.replies.get(0).getProperties().getUserProperties()) {
			if (p.getKey().equals("status")) {
				return p.getValue();
			}
		}
		return null;
	}

	// ----- 0088-FEAT: reasons ------------------------------------------------------------------------

	@Test
	void aSuccessfulReplyHasTheSuccessReason() throws Exception {
		RecordingPublisher publisher = new RecordingPublisher();
		handler(publisher).messageArrived("diaries/rpc/request", request("{\"function\":\"health\",\"args\":{}}"));
		assertEquals("{\"code\":200,\"reason\":\"success\",\"inserts\":[]}", statusOf(publisher));
		assertEquals("{\"status\":\"UP\"}", new String(publisher.replies.get(0).getPayload(), StandardCharsets.UTF_8));
	}

	@Test
	void aRefusalSendsItsCodeAndTypedInsertsAndNoPayloadData() throws Exception {
		RecordingPublisher publisher = new RecordingPublisher();
		handler(publisher).messageArrived("diaries/rpc/request", request("{\"function\":\"refusing\",\"args\":{}}"));
		assertEquals("{\"code\":409,\"reason\":\"fragmentChanged\",\"inserts\":[42]}", statusOf(publisher));
		assertEquals("null", new String(publisher.replies.get(0).getPayload(), StandardCharsets.UTF_8));
		assertTrue(capture.at("info").get(0).text().contains("status=409 fragmentChanged [42] in="),
				capture.at("info").toString());
		assertTrue(capture.at("error").isEmpty(), capture.lines.toString());
	}

	@Test
	void anUnhandledExceptionIsAnUnexpectedErrorWithTheCorrelationReference() throws Exception {
		RecordingPublisher publisher = new RecordingPublisher();
		handler(publisher).messageArrived("diaries/rpc/request", request("{\"function\":\"throwing\",\"args\":{}}"));
		String status = statusOf(publisher);
		assertEquals("{\"code\":500,\"reason\":\"unexpectedError\",\"inserts\":[\"68f2945f\"]}", status);
		String payload = new String(publisher.replies.get(0).getPayload(), StandardCharsets.UTF_8);
		assertFalse(payload.contains(EXCEPTION_TEXT), payload);
		List<Line> error = capture.at("error");
		assertEquals(1, error.size(), capture.lines.toString());
		assertTrue(error.get(0).text().contains("ref=") && error.get(0).text().contains("68f2945f"), error.toString());
		assertTrue(error.get(0).text().contains(EXCEPTION_TEXT), "the full error is in the server log");
		assertTrue(capture.at("warn").get(0).text().contains("status=500 unexpectedError [68f2945f]"),
				capture.at("warn").toString());
	}

	@Test
	void anUnexpectedRefusalFromAHandlerGetsTheReferenceAndLogsItsCause() throws Exception {
		RecordingPublisher publisher = new RecordingPublisher();
		handler(publisher).messageArrived("diaries/rpc/request", request("{\"function\":\"unexpected\",\"args\":{}}"));
		assertEquals("{\"code\":500,\"reason\":\"unexpectedError\",\"inserts\":[\"68f2945f\"]}", statusOf(publisher));
		List<Line> error = capture.at("error");
		assertEquals(1, error.size(), capture.lines.toString());
		assertTrue(error.get(0).text().contains(EXCEPTION_TEXT), error.toString());
	}

	@Test
	void anUnknownFunctionIsNamedInItsValueSanitised() throws Exception {
		RecordingPublisher publisher = new RecordingPublisher();
		handler(publisher).messageArrived("diaries/rpc/request", request("{\"function\":\"nosuch\",\"args\":{}}"));
		assertEquals("{\"code\":400,\"reason\":\"functionUnknown\",\"inserts\":[\"nosuch\"]}", statusOf(publisher));
	}

	@Test
	void aMissingFunctionHasItsCode() throws Exception {
		RecordingPublisher publisher = new RecordingPublisher();
		handler(publisher).messageArrived("diaries/rpc/request", request("{\"args\":{}}"));
		assertEquals("{\"code\":400,\"reason\":\"functionMissing\",\"inserts\":[]}", statusOf(publisher));
	}

	// 0091-DEF: an oversized request is refused with a reason, not dropped in silence.

	@Test
	void anOversizedRequestIsRefusedWithTheLimitAndItsSize() throws Exception {
		RecordingPublisher publisher = new RecordingPublisher();
		MessageHandler handler = handler(publisher);
		handler.setMaxRequestBytes(100);
		MqttMessage big = request(SIGNIN + " ".repeat(200));
		int size = big.getPayload().length;

		handler.messageArrived("diaries/rpc/request", big);

		assertEquals(1, publisher.replies.size(), "the caller gets a reply");
		assertEquals("{\"code\":413,\"reason\":\"requestTooLarge\",\"inserts\":[100," + size + "]}",
				statusOf(publisher));
		assertEquals("null", new String(publisher.replies.get(0).getPayload(), StandardCharsets.UTF_8));
		List<Line> warn = capture.at("warn");
		assertEquals(1, warn.size(), capture.lines.toString());
		assertTrue(warn.get(0).text().contains("refusing oversized request"), warn.toString());
		assertTrue(warn.get(0).text().contains(" " + size + " 100 diaries/rpc/request"), warn.toString());
		assertTrue(warn.get(0).text().contains("68f2945f"), warn.toString());
		List<Line> info = capture.at("info");
		assertEquals(1, info.size(), capture.lines.toString());
		assertTrue(info.get(0).text().contains("RPC ? client=diaries-editor-1797535093460 corr=68f2945f status=413 requestTooLarge [100, "
				+ size + "]"), info.toString());
		capture.assertNoneContain(CANARY_PASSWORD);
		capture.assertNoneContain(CANARY_TOKEN);
	}

	@Test
	void aRequestAtTheLimitIsHandledNormally() throws Exception {
		RecordingPublisher publisher = new RecordingPublisher();
		MessageHandler handler = handler(publisher);
		MqttMessage message = request(SIGNIN);
		handler.setMaxRequestBytes(message.getPayload().length);
		handler.messageArrived("diaries/rpc/request", message);
		assertEquals("{\"code\":200,\"reason\":\"success\",\"inserts\":[]}", statusOf(publisher));
	}

	@Test
	void anOversizedRequestWithNoReplyTopicIsDroppedAndLogged() throws Exception {
		RecordingPublisher publisher = new RecordingPublisher();
		MessageHandler handler = handler(publisher);
		handler.setMaxRequestBytes(10);
		MqttMessage big = request(SIGNIN);
		big.getProperties().setResponseTopic(null);

		handler.messageArrived("diaries/rpc/request", big);

		assertTrue(publisher.replies.isEmpty());
		List<Line> warn = capture.at("warn");
		assertEquals(1, warn.size(), capture.lines.toString());
		assertTrue(warn.get(0).text().contains("dropping request with no responseTopic"), warn.toString());
		assertTrue(warn.get(0).text().contains("and oversized: " + big.getPayload().length + " bytes > limit 10"),
				warn.toString());
		capture.assertNoneContain(CANARY_PASSWORD);
	}

	@Test
	void theRequestLimitDefaultsTo20MiBAndMustBePositive() {
		MessageHandler handler = new MessageHandler(capture::logger);
		assertEquals(20 * 1024 * 1024, handler.getMaxRequestBytes());
		assertEquals(MessageHandler.DEFAULT_MAX_REQUEST_BYTES, handler.getMaxRequestBytes());
		assertThrows(IllegalArgumentException.class, () -> handler.setMaxRequestBytes(0));
		handler.setMaxRequestBytes(31_457_280);
		assertEquals(31_457_280, handler.getMaxRequestBytes());
	}

	// 0091-DEF (0.0.15): a long string near the request limit is read, not refused as undecodable.

	private static MqttMessage withLongString(int length) {
		return request("{\"function\":\"signin\",\"args\":{\"blob\":\"" + "A".repeat(length) + "\"}}");
	}

	@Test
	void aStringLongerThanJacksonsDefaultIsReadUpToTheRequestLimit() throws Exception {
		RecordingPublisher publisher = new RecordingPublisher();
		MessageHandler handler = handler(publisher);
		handler.setMaxRequestBytes(31_457_280);
		assertEquals(31_457_280, handler.getMaxStringLength());

		handler.messageArrived("diaries/rpc/request", withLongString(21_000_000));

		assertEquals("{\"code\":200,\"reason\":\"success\",\"inserts\":[]}", statusOf(publisher));
	}

	@Test
	void theStringLimitIsNeverBelowJacksonsDefault() {
		MessageHandler handler = new MessageHandler(capture::logger);
		assertEquals(MessageHandler.DEFAULT_MAX_REQUEST_BYTES, handler.getMaxStringLength());
		handler.setMaxRequestBytes(1_000);
		assertEquals(com.fasterxml.jackson.core.StreamReadConstraints.DEFAULT_MAX_STRING_LEN, handler.getMaxStringLength());
	}
}
