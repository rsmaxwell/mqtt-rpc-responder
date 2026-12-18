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

import com.fasterxml.jackson.databind.ObjectMapper;
import com.rsmaxwell.mqtt.rpc.common.Adapter;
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
 */
public class MessageHandler extends Adapter implements MqttCallback {

	/** Prefix of the logger names used for log groups; see {@link RequestHandler#getLogGroup()}. */
	public static final String GROUP_LOGGER_PREFIX = "com.rsmaxwell.mqtt.rpc.responder.group.";

	/** The status message of a request whose payload cannot be decoded (no parser text, 0082-DEF). */
	static final String UNDECODABLE_REQUEST = "invalid request: could not be decoded";

	static final int MAX_REASON_LENGTH = 200;
	static final int MAX_LOGGED_ARG_NAMES = 50;

	private static final Pattern IDENTIFIER = Pattern.compile("[A-Za-z][A-Za-z0-9_]{0,63}");
	private static final Pattern CLIENT = Pattern.compile("[A-Za-z0-9_.-]{1,64}");
	private static final Pattern CORRELATION = Pattern.compile("[A-Za-z0-9-]{1,8}");
	private static final Pattern CONTROL = Pattern.compile("\\p{Cntrl}");

	private static final int MAX_REQUEST_BYTES = 20 * 1024 * 1024; // e.g. 20 MiB

	private final Function<String, Logger> loggerFactory;
	private final Logger log;
	private final Map<String, Logger> groupLoggers = new HashMap<>();

	private MqttAsyncClient publisherClient;
	private MqttAsyncClient listenerClient;
	private Object ctx;
	private HashMap<String, RequestHandler> handlers;
	private ObjectMapper mapper = new ObjectMapper();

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

		if (payload.length > MAX_REQUEST_BYTES) {
			log.warn("dropping oversized request: {} bytes > limit {} on topic {}", payload.length, MAX_REQUEST_BYTES, topic);
			return;
		}

		MqttProperties requestProperties = message.getProperties();
		if (requestProperties == null) {
			log.warn("dropping request with no properties");
			return;
		}

		byte[] correlationData = requestProperties.getCorrelationData();
		if (correlationData == null) {
			log.warn("dropping request with no correlationData");
			return;
		}

		String responseTopic = requestProperties.getResponseTopic();
		if (responseTopic == null) {
			log.warn("dropping request with no responseTopic");
			return;
		}

		if (responseTopic.length() <= 0) {
			log.warn("dropping request with empty responseTopic");
			return;
		}

		Outcome outcome = getOutcome(message, requestProperties.getUserProperties());
		Response response = outcome.response() == null
				? Response.status(Status.INTERNAL_ERROR, "discarding request because response was null")
				: outcome.response();

		MqttMessage responseMessage = getResponseMessage(message, response);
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

	private Outcome getOutcome(MqttMessage requestMessage, List<UserProperty> userProperties) {

		byte[] payload = requestMessage.getPayload();

		Request request;

		try {
			String payloadString = new String(payload, StandardCharsets.UTF_8);
			request = mapper.readValue(payloadString, Request.class);
		} catch (Exception e) {
			// 0082-DEF: parser messages can quote the input (for example an unquoted password),
			// so neither the reply nor the log carries them; only the exception class is logged.
			log.debug("request could not be decoded: {}", e.getClass().getSimpleName());
			return new Outcome(null, null, List.of(), Response.status(Status.BAD_REQUEST, UNDECODABLE_REQUEST));
		}

		if (request == null) {
			return new Outcome(null, null, List.of(), Response.status(Status.BAD_REQUEST, "missing request"));
		}

		String function = request.function();
		Collection<String> argNames = request.args() == null ? List.of() : request.args().keySet();

		if (function == null) {
			return new Outcome(null, null, argNames, Response.status(Status.BAD_REQUEST, "missing function"));
		}

		if (function.isEmpty()) {
			return new Outcome(function, null, argNames, Response.status(Status.BAD_REQUEST, "empty function"));
		}

		RequestHandler handler = handlers.get(function);

		if (handler == null) {
			return new Outcome(function, null, argNames,
					Response.status(Status.BAD_REQUEST, String.format("unexpected function: %s", function)));
		}

		try {
			return new Outcome(function, handler, argNames, handler.handleRequest(ctx, request.args(), userProperties));
		} catch (ExpiredJwtException e) {
			return new Outcome(function, handler, argNames, Response.status(Status.BAD_REQUEST, e.getMessage()));
		} catch (RpcStatusException e) {
			return new Outcome(function, handler, argNames, Response.status(e.getStatus(), e.getMessage()));
		} catch (Exception e) {
			log.error("Unhandled exception while handling request", e);
			return new Outcome(function, handler, argNames, Response.status(Status.INTERNAL_ERROR, e.getMessage()));
		}
	}

	private MqttMessage getResponseMessage(MqttMessage requestMessage, Response response) {

		byte[] payload = null;
		try {
			payload = mapper.writeValueAsBytes(response.payload());
		} catch (Exception e) {
			log.error("Failed to serialize RPC response", e);
			Response fallback = Response.status(Status.INTERNAL_ERROR, "Failed to serialize RPC response");
			try {
				payload = mapper.writeValueAsBytes(fallback.payload());
			} catch (Exception fallbackException) {
				log.error("Failed to serialize fallback RPC response", fallbackException);

				// Last-resort hard-coded JSON. Avoids returning null or crashing
				// while trying to report an error about error-reporting.
				String hardcodedFallback = "{\"status\":{\"code\":500,\"message\":\"Failed to serialize RPC response\"}}";
				payload = hardcodedFallback.getBytes(StandardCharsets.UTF_8);
			}
		}

		int qos = 1;
		MqttProperties properties = new MqttProperties();
		properties.setCorrelationData(requestMessage.getProperties().getCorrelationData());

		List<UserProperty> userProperties = properties.getUserProperties();
		userProperties.add(new UserProperty("status", getStatusAsJson(response.status())));

		MqttMessage responseMessage = new MqttMessage(payload);
		responseMessage.setProperties(properties);
		responseMessage.setQos(qos);
		return responseMessage;
	}

	public String getStatusAsJson(Status status) {
		String json = "";
		try {
			json = mapper.writer().writeValueAsString(status);
		} catch (Exception e) {
			json = "{ \"code\": 500, \"message\": \"internal error\"}";
		}
		return json;
	}

	/**
	 * Writes the summary of one request (0082-DEF), to the handler's log group logger if it has
	 * one: INFO, or WARN for status 500 and above or when the reply could not be sent; and at
	 * DEBUG the argument names. Subclasses that reply to some requests themselves call this so
	 * that those requests are logged in the same way. Nothing from the payloads or the MQTT
	 * properties is written except a plain function name, the client part of the reply topic,
	 * the first characters of the correlation data, the status and its reason, and sizes.
	 */
	protected void logRequestSummary(String function, RequestHandler handler, Collection<String> argNames,
			String responseTopic, byte[] correlationData, Response response, int inBytes, int outBytes,
			long startNanos, boolean replySent) {

		Logger logger = loggerFor(handler);
		String safeFunction = safeFunction(function);
		String corr = correlationOf(correlationData);
		long millis = (System.nanoTime() - startNanos) / 1_000_000L;

		String line = formatSummary(safeFunction, clientOf(responseTopic), corr, response, inBytes, outBytes, millis);
		Status status = response == null ? Status.INTERNAL_ERROR : response.status();
		if (!replySent) {
			logger.warn(line + " (reply not sent)");
		} else if (status != null && status.code() >= 500) {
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
		Status status = response == null ? Status.INTERNAL_ERROR : response.status();
		int code = status == null ? 0 : status.code();
		StringBuilder line = new StringBuilder("RPC ");
		line.append(function).append(" client=").append(client).append(" corr=").append(corr);
		line.append(" status=").append(code);
		if (code != 200) {
			line.append(" \"").append(sanitiseReason(reasonOf(response, status))).append('"');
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

	/** The reason for a non-200 status: a string payload (the usual error text), else the status message. */
	private static String reasonOf(Response response, Status status) {
		if (response != null && response.payload() instanceof String text && !text.isBlank()) {
			return text;
		}
		return status == null || status.message() == null ? "" : status.message();
	}

	static String sanitiseReason(String reason) {
		if (reason == null) {
			return "";
		}
		String clean = CONTROL.matcher(reason).replaceAll(" ").replace('"', '\'').strip();
		if (clean.length() > MAX_REASON_LENGTH) {
			clean = clean.substring(0, MAX_REASON_LENGTH) + "...";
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
