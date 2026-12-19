package com.rsmaxwell.mqtt.rpc.responder;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.regex.Pattern;

import org.eclipse.paho.mqttv5.client.MqttAsyncClient;
import org.eclipse.paho.mqttv5.client.MqttCallback;
import org.eclipse.paho.mqttv5.client.MqttDisconnectResponse;
import org.eclipse.paho.mqttv5.common.MqttException;
import org.eclipse.paho.mqttv5.common.MqttMessage;
import org.eclipse.paho.mqttv5.common.packet.MqttProperties;
import org.eclipse.paho.mqttv5.common.packet.UserProperty;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.rsmaxwell.mqtt.rpc.common.Adapter;
import com.rsmaxwell.mqtt.rpc.common.Reasons;
import com.rsmaxwell.mqtt.rpc.common.Request;
import com.rsmaxwell.mqtt.rpc.common.Response;
import com.rsmaxwell.mqtt.rpc.common.Status;
import com.rsmaxwell.mqtt.rpc.exceptions.RpcStatusException;

import io.jsonwebtoken.ExpiredJwtException;

/**
 * Dispatches RPC requests to their handlers and publishes the replies.
 *
 * Logging (0082-DEF): request and reply payloads and MQTT properties are never logged, at any
 * level, because they carry passwords and tokens. Each request leaves one summary line after
 * its reply is sent (INFO; WARN for status 500 and above), and at DEBUG the names (never the
 * values) of its arguments. A handler may put its lines in a log group of its own
 * ({@link RequestHandler#getLogGroup()}).
 *
 * Reasons (0088-FEAT; typed inserts 0090-CHG): every reply carries its {@link Status} (code, reason, inserts) as the
 * {@code status} user property, and its payload carries data only. The library's own refusals use
 * the codes in {@link Reasons}. A failure nobody anticipated is sent as 500 {@code unexpectedError}
 * with the request's correlation reference (the {@code corr} of the summary line) as its insert, and
 * the exception is logged here with the same reference; its text is never sent.
 */
public class MessageHandler extends Adapter implements MqttCallback {

	/** Prefix of the logger names used for log groups; see {@link RequestHandler#getLogGroup()}. */
	public static final String GROUP_LOGGER_PREFIX = "com.rsmaxwell.mqtt.rpc.responder.group.";

	static final int MAX_REASON_LENGTH = 200;
	static final int MAX_VALUE_LENGTH = 64;
	static final int MAX_LOGGED_ARG_NAMES = 50;

	private static final Pattern IDENTIFIER = Pattern.compile("[A-Za-z][A-Za-z0-9_]{0,63}");
	private static final Pattern CLIENT = Pattern.compile("[A-Za-z0-9_.-]{1,64}");
	private static final Pattern CORRELATION = Pattern.compile("[A-Za-z0-9-]{1,8}");
	private static final Pattern CONTROL = Pattern.compile("\\p{Cntrl}");

	/** The default largest request payload accepted, in bytes (20 MiB). See {@link #setMaxRequestBytes}. */
	public static final int DEFAULT_MAX_REQUEST_BYTES = 20 * 1024 * 1024;

	private volatile int maxRequestBytes = DEFAULT_MAX_REQUEST_BYTES;

	private final Function<String, Logger> loggerFactory;
	private final Logger log;
	private final Map<String, Logger> groupLoggers = new HashMap<>();

	private MqttAsyncClient publisherClient;
	private MqttAsyncClient listenerClient;
	private Object ctx;
	private HashMap<String, RequestHandler> handlers;
	private volatile ObjectMapper mapper = mapperFor(DEFAULT_MAX_REQUEST_BYTES);

	private Object keepRunning = new Object();

	public MessageHandler() {
		this(LoggerFactory::getLogger);
	}

	/** For tests: supply the loggers. */
	MessageHandler(Function<String, Logger> loggerFactory) {
		this.loggerFactory = loggerFactory;
		this.log = loggerFactory.apply(MessageHandler.class.getName());
		handlers = new HashMap<String, RequestHandler>();
	}

	/**
	 * Registers a handler. Its log group, if any, must be a plain identifier; otherwise this
	 * throws {@link IllegalArgumentException}, so a mistake is found at start-up.
	 */
	public void putHandler(String key, RequestHandler handler) {
		String group = handler == null ? null : handler.getLogGroup();
		if (group != null) {
			if (!IDENTIFIER.matcher(group).matches()) {
				throw new IllegalArgumentException("invalid log group for handler '" + key + "': " + group);
			}
			groupLoggers.computeIfAbsent(group, g -> loggerFactory.apply(GROUP_LOGGER_PREFIX + g));
		}
		handlers.put(key, handler);
	}

	/**
	 * 0091-DEF: sets the largest request payload accepted, in bytes. A larger request is refused with
	 * 413 {@code requestTooLarge} (maximum, actual) when it names a reply topic and correlation data,
	 * and is otherwise logged and dropped. Keep it below the broker's maximum packet size.
	 */
	public void setMaxRequestBytes(int maxRequestBytes) {
		if (maxRequestBytes <= 0) {
			throw new IllegalArgumentException("maxRequestBytes must be positive: " + maxRequestBytes);
		}
		this.maxRequestBytes = maxRequestBytes;
		this.mapper = mapperFor(maxRequestBytes);
	}

	/**
	 * 0091-DEF (0.0.15): Jackson refuses a single string longer than its default (20,000,000
	 * characters), which a base64 upload near the request limit exceeds. A string can never be longer
	 * than the request itself, so allow strings up to the request limit (never below the default).
	 */
	static ObjectMapper mapperFor(int maxRequestBytes) {
		int maxString = Math.max(StreamReadConstraints.DEFAULT_MAX_STRING_LEN, maxRequestBytes);
		JsonFactory factory = JsonFactory.builder()
				.streamReadConstraints(StreamReadConstraints.builder().maxStringLength(maxString).build())
				.build();
		return new ObjectMapper(factory);
	}

	int getMaxStringLength() {
		return mapper.getFactory().streamReadConstraints().getMaxStringLength();
	}

	public int getMaxRequestBytes() {
		return maxRequestBytes;
	}

	/** 0091-DEF: added to a drop warning when the dropped request was also too large. */
	static String oversizeNote(int bytes, int limit) {
		return bytes > limit ? " (and oversized: " + bytes + " bytes > limit " + limit + ")" : "";
	}

	public void setPublisherClient(MqttAsyncClient client) {
		this.publisherClient = client;
	}

	public MqttAsyncClient getPublisherClient() {
		return this.publisherClient;
	}

	public void setListenerClient(MqttAsyncClient client) {
		this.listenerClient = client;
	}

	public MqttAsyncClient getListenerClient() {
		return this.listenerClient;
	}

	public void setContext(Object ctx) {
		this.ctx = ctx;
	}

	public void waitForCompletion() throws InterruptedException {
		synchronized (keepRunning) {
			keepRunning.wait();
		}
	}

	@Override
	public void messageArrived(String topic, MqttMessage message) throws Exception {

		long startNanos = System.nanoTime();

		byte[] payload = message.getPayload();
		if (payload == null) {
			log.warn("dropping request with no payload on topic {}", topic);
			return;
		}

		int limit = maxRequestBytes;
		boolean oversized = payload.length > limit;

		MqttProperties requestProperties = message.getProperties();
		if (requestProperties == null) {
			log.warn("dropping request with no properties{}", oversizeNote(payload.length, limit));
			return;
		}

		byte[] correlationData = requestProperties.getCorrelationData();
		if (correlationData == null) {
			log.warn("dropping request with no correlationData{}", oversizeNote(payload.length, limit));
			return;
		}

		String responseTopic = requestProperties.getResponseTopic();
		if (responseTopic == null) {
			log.warn("dropping request with no responseTopic{}", oversizeNote(payload.length, limit));
			return;
		}

		if (responseTopic.length() <= 0) {
			log.warn("dropping request with empty responseTopic{}", oversizeNote(payload.length, limit));
			return;
		}

		String corr = correlationOf(correlationData);
		Outcome outcome;
		if (oversized) {
			// 0091-DEF: refuse without reading the payload, so the caller is not left waiting.
			log.warn("refusing oversized request: {} bytes > limit {} on topic {}; ref={}", payload.length, limit, topic,
					corr);
			outcome = new Outcome(null, null, List.of(), Response.refusal(Status.PAYLOAD_TOO_LARGE,
					Reasons.REQUEST_TOO_LARGE, (long) limit, (long) payload.length));
		} else {
			outcome = getOutcome(message, requestProperties.getUserProperties(), corr);
		}
		Response response = outcome.response();
		if (response == null) {
			log.error("handler for '{}' returned no response; ref={}", safeFunction(outcome.function()), corr);
			response = Response.refusal(Status.INTERNAL_ERROR, Reasons.UNEXPECTED_ERROR, corr);
		}

		Reply reply = getReply(message, response, corr);
		MqttMessage responseMessage = reply.message();
		response = reply.response();
		int outBytes = responseMessage.getPayload() == null ? 0 : responseMessage.getPayload().length;

		try {
			publisherClient.publish(responseTopic, responseMessage).waitForCompletion();
		} catch (Exception e) {
			logRequestSummary(outcome.function(), outcome.handler(), outcome.argNames(), responseTopic, correlationData,
					response, payload.length, outBytes, startNanos, false);
			throw e;
		}
		logRequestSummary(outcome.function(), outcome.handler(), outcome.argNames(), responseTopic, correlationData,
				response, payload.length, outBytes, startNanos, true);

		if (response.quit()) {
			log.debug("quitting");
			synchronized (keepRunning) {
				keepRunning.notify();
			}
			return;
		}
	}

	/** What one request turned out to be, for its reply and its summary line. */
	private record Outcome(String function, RequestHandler handler, Collection<String> argNames, Response response) {
	}

	private Outcome getOutcome(MqttMessage requestMessage, List<UserProperty> userProperties, String corr) {

		byte[] payload = requestMessage.getPayload();

		Request request;

		try {
			String payloadString = new String(payload, StandardCharsets.UTF_8);
			request = mapper.readValue(payloadString, Request.class);
		} catch (Exception e) {
			// 0082-DEF: parser messages can quote the input (for example an unquoted password),
			// so neither the reply nor the log carries them; only the exception class is logged.
			log.debug("request could not be decoded: {}", e.getClass().getSimpleName());
			return new Outcome(null, null, List.of(), Response.refusal(Status.BAD_REQUEST, Reasons.REQUEST_UNDECODABLE));
		}

		if (request == null) {
			return new Outcome(null, null, List.of(), Response.refusal(Status.BAD_REQUEST, Reasons.REQUEST_MISSING));
		}

		String function = request.function();
		Collection<String> argNames = request.args() == null ? List.of() : request.args().keySet();

		if (function == null) {
			return new Outcome(null, null, argNames, Response.refusal(Status.BAD_REQUEST, Reasons.FUNCTION_MISSING));
		}

		if (function.isEmpty()) {
			return new Outcome(function, null, argNames, Response.refusal(Status.BAD_REQUEST, Reasons.FUNCTION_MISSING));
		}

		RequestHandler handler = handlers.get(function);

		if (handler == null) {
			return new Outcome(function, null, argNames,
					Response.refusal(Status.BAD_REQUEST, Reasons.FUNCTION_UNKNOWN, sanitiseValue(function)));
		}

		try {
			return new Outcome(function, handler, argNames, handler.handleRequest(ctx, request.args(), userProperties));
		} catch (ExpiredJwtException e) {
			return new Outcome(function, handler, argNames, Response.refusal(Status.BAD_REQUEST, Reasons.TOKEN_EXPIRED));
		} catch (RpcStatusException e) {
			Status status = e.getStatus();
			if (status == null) {
				log.error("refusal without a status while handling '{}'; ref={}", safeFunction(function), corr, e);
				status = Status.of(Status.INTERNAL_ERROR, Reasons.UNEXPECTED_ERROR, corr);
			} else if (Reasons.UNEXPECTED_ERROR.equals(status.reason())) {
				log.error("unexpected error while handling '{}'; ref={}", safeFunction(function), corr,
						e.getCause() == null ? e : e.getCause());
				if (status.inserts().isEmpty()) {
					status = Status.of(status.code(), status.reason(), corr);
				}
			}
			return new Outcome(function, handler, argNames, Response.status(status, null));
		} catch (Exception e) {
			log.error("Unhandled exception while handling '{}'; ref={}", safeFunction(function), corr, e);
			return new Outcome(function, handler, argNames,
					Response.refusal(Status.INTERNAL_ERROR, Reasons.UNEXPECTED_ERROR, corr));
		}
	}

	/** The reply message, and the response it was built from (which differs if the payload could not be written). */
	private record Reply(MqttMessage message, Response response) {
	}

	private Reply getReply(MqttMessage requestMessage, Response response, String corr) {

		byte[] payload;
		try {
			payload = mapper.writeValueAsBytes(response.payload());
		} catch (Exception e) {
			log.error("Failed to serialize RPC response; ref={}", corr, e);
			response = new Response(Status.of(Status.INTERNAL_ERROR, Reasons.UNEXPECTED_ERROR, corr), null,
					response.quit());
			payload = "null".getBytes(StandardCharsets.UTF_8);
		}

		int qos = 1;
		MqttProperties properties = new MqttProperties();
		properties.setCorrelationData(requestMessage.getProperties().getCorrelationData());

		List<UserProperty> userProperties = properties.getUserProperties();
		userProperties.add(new UserProperty("status", getStatusAsJson(response.status())));

		MqttMessage responseMessage = new MqttMessage(payload);
		responseMessage.setProperties(properties);
		responseMessage.setQos(qos);
		return new Reply(responseMessage, response);
	}

	public String getStatusAsJson(Status status) {
		String json = "";
		try {
			json = mapper.writer().writeValueAsString(status);
		} catch (Exception e) {
			json = "{\"code\":500,\"reason\":\"unexpectedError\",\"inserts\":[]}";
		}
		return json;
	}

	/**
	 * Writes the summary of one request (0082-DEF), to the handler's log group logger if it has
	 * one: INFO, or WARN for status 500 and above or when the reply could not be sent; and at
	 * DEBUG the argument names. Subclasses that reply to some requests themselves call this so
	 * that those requests are logged in the same way. Nothing from the payloads or the MQTT
	 * properties is written except a plain function name, the client part of the reply topic,
	 * the first characters of the correlation data, the status with its reason and inserts, and sizes.
	 */
	protected void logRequestSummary(String function, RequestHandler handler, Collection<String> argNames,
			String responseTopic, byte[] correlationData, Response response, int inBytes, int outBytes,
			long startNanos, boolean replySent) {

		Logger logger = loggerFor(handler);
		String safeFunction = safeFunction(function);
		String corr = correlationOf(correlationData);
		long millis = (System.nanoTime() - startNanos) / 1_000_000L;

		String line = formatSummary(safeFunction, clientOf(responseTopic), corr, response, inBytes, outBytes, millis);
		Status status = response == null ? null : response.status();
		if (!replySent) {
			logger.warn(line + " (reply not sent)");
		} else if (status == null || status.code() >= 500) {
			logger.warn(line);
		} else {
			logger.info(line);
		}

		if (logger.isDebugEnabled()) {
			logger.debug(formatArgNames(safeFunction, corr, argNames));
		}
	}

	private Logger loggerFor(RequestHandler handler) {
		if (handler == null) {
			return log;
		}
		String group = handler.getLogGroup();
		if (group == null) {
			return log;
		}
		Logger logger = groupLoggers.get(group);
		return logger == null ? log : logger;
	}

	static String formatSummary(String function, String client, String corr, Response response, int inBytes,
			int outBytes, long millis) {
		Status status = response == null ? null : response.status();
		int code = status == null ? 0 : status.code();
		StringBuilder line = new StringBuilder("RPC ");
		line.append(function).append(" client=").append(client).append(" corr=").append(corr);
		line.append(" status=").append(code);
		if (code != Status.OK) {
			line.append(' ').append(reasonText(status));
		}
		line.append(" in=").append(inBytes).append("B out=").append(outBytes).append("B ").append(millis).append("ms");
		return line.toString();
	}

	static String formatArgNames(String function, String corr, Collection<String> argNames) {
		List<String> names = new ArrayList<>();
		if (argNames != null) {
			for (String name : argNames) {
				names.add(name != null && IDENTIFIER.matcher(name).matches() ? name : "?");
			}
		}
		names.sort(null);
		if (names.size() > MAX_LOGGED_ARG_NAMES) {
			names = new ArrayList<>(names.subList(0, MAX_LOGGED_ARG_NAMES));
			names.add("...");
		}
		return "RPC " + function + " corr=" + corr + " args=" + names;
	}

	/** The reason and inserts of a non-200 status for the summary line: {@code fieldTooShort [username, 3]}. */
	static String reasonText(Status status) {
		if (status == null) {
			return "?";
		}
		String reason = status.reason() != null && IDENTIFIER.matcher(status.reason()).matches() ? status.reason() : "?";
		if (status.inserts().isEmpty()) {
			return reason;
		}
		StringBuilder values = new StringBuilder();
		for (Object value : status.inserts()) {
			if (values.length() > 0) {
				values.append(", ");
			}
			values.append(sanitiseValue(String.valueOf(value)));
		}
		String text = values.toString();
		if (text.length() > MAX_REASON_LENGTH) {
			text = text.substring(0, MAX_REASON_LENGTH) + "...";
		}
		return reason + " [" + text + "]";
	}

	/** A value with control characters and double quotes replaced, at most 64 characters. */
	static String sanitiseValue(String value) {
		if (value == null) {
			return "";
		}
		String clean = CONTROL.matcher(value).replaceAll(" ").replace('"', '\'').strip();
		if (clean.length() > MAX_VALUE_LENGTH) {
			clean = clean.substring(0, MAX_VALUE_LENGTH) + "...";
		}
		return clean;
	}

	static String safeFunction(String function) {
		return function != null && IDENTIFIER.matcher(function).matches() ? function : "?";
	}

	/** The client part of a reply topic: the segment before a final "response", else the last segment. */
	static String clientOf(String responseTopic) {
		if (responseTopic == null) {
			return "?";
		}
		String[] segments = responseTopic.split("/");
		if (segments.length == 0) {
			return "?";
		}
		String client = segments[segments.length - 1];
		if (segments.length > 1 && "response".equals(client)) {
			client = segments[segments.length - 2];
		}
		return CLIENT.matcher(client).matches() ? client : "?";
	}

	static String correlationOf(byte[] correlationData) {
		if (correlationData == null || correlationData.length == 0) {
			return "?";
		}
		String text = new String(correlationData, StandardCharsets.UTF_8);
		String first = text.substring(0, Math.min(8, text.length()));
		return CORRELATION.matcher(first).matches() ? first : "?";
	}

	@Override
	public void disconnected(MqttDisconnectResponse response) {
		log.warn("MQTT disconnected: " + response.getReasonString());
	}

	@Override
	public void mqttErrorOccurred(MqttException exception) {
		log.error("MQTT error: ", exception);
	}

	@Override
	public void connectComplete(boolean reconnect, String serverURI) {
		log.info("MQTT connect complete (reconnect=" + reconnect + ")");
	}
}
