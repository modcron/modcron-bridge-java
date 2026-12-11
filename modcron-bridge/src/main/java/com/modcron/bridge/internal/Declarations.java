package com.modcron.bridge.internal;

import com.modcron.bridge.Attachment;
import com.modcron.bridge.BridgeAnswer;
import com.modcron.bridge.BridgeContext;
import com.modcron.bridge.BridgeEvent;
import com.modcron.bridge.BridgeHandler;
import com.modcron.bridge.protocol.Frame;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.RecordComponent;
import java.lang.reflect.Type;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.NullNode;
import tools.jackson.databind.node.ObjectNode;

/** The app's events and handlers, read from their annotations, and the offers built from them. */
public final class Declarations {
  /**
   * An event the app sends.
   *
   * @param name its name
   * @param description its description
   * @param type its record class
   * @param example an example payload
   */
  public record Event(String name, String description, Class<?> type, JsonNode example) {}

  /** A handler of a name the app takes. */
  public static final class Handler {
    private final String name;
    private final String description;
    private final Object target;
    private final Method method;
    private final Type requestType;
    private final int requestIndex;
    private final int contextIndex;
    private final JsonNode example;

    Handler(String name, String description, Object target, Method method, Type requestType, int requestIndex,
        int contextIndex, JsonNode example) {
      this.name = name;
      this.description = description;
      this.target = target;
      this.method = method;
      this.requestType = requestType;
      this.requestIndex = requestIndex;
      this.contextIndex = contextIndex;
      this.example = example;
    }

    /** {@return the name it takes} */
    public String name() {
      return name;
    }

    /** {@return whether it answers (does not return void)} */
    public boolean answers() {
      return method.getReturnType() != void.class && method.getReturnType() != Void.class;
    }

    /**
     * Runs the handler.
     *
     * @param mapper reads the payload and writes the answer
     * @param payload the message's payload
     * @param context the message's context
     * @return the answer as JSON (JSON null for none) and its attachments
     * @throws HandlerFailed with the handler's words if it threw, or if the payload does not fit its parameter
     */
    public Invoked invoke(JsonMapper mapper, JsonNode payload, BridgeContext context) throws HandlerFailed {
      Object[] args = new Object[method.getParameterCount()];
      if (requestIndex >= 0) {
        try {
          args[requestIndex] = mapper.readerFor(mapper.constructType(requestType)).readValue(payload);
        } catch (JacksonException e) {
          throw new HandlerFailed("the payload does not fit " + name + ": " + e.getOriginalMessage());
        }
      }
      if (contextIndex >= 0) {
        args[contextIndex] = context;
      }
      Object result;
      try {
        result = method.invoke(target, args);
      } catch (InvocationTargetException e) {
        Throwable cause = e.getCause();
        String words = cause.getMessage() == null || cause.getMessage().isBlank()
            ? cause.getClass().getSimpleName() : cause.getMessage();
        throw new HandlerFailed(words);
      } catch (IllegalAccessException e) {
        throw new IllegalStateException("cannot call the handler " + method, e);
      }
      List<Attachment> attachments = List.of();
      if (result instanceof BridgeAnswer answer) {
        result = answer.value();
        attachments = answer.attachments();
      }
      return new Invoked(result == null ? NullNode.getInstance() : mapper.valueToTree(result), attachments);
    }
  }

  /**
   * What a handler gave back.
   *
   * @param payload the answer as JSON
   * @param attachments files to attach to the answer
   */
  public record Invoked(JsonNode payload, List<Attachment> attachments) {}

  /** A handler threw, or its payload did not fit. */
  public static final class HandlerFailed extends Exception {
    private static final long serialVersionUID = 1L;

    HandlerFailed(String words) {
      super(words);
    }
  }

  private static final JsonNodeFactory NODES = JsonNodeFactory.instance;
  private final Map<Class<?>, Event> events = new LinkedHashMap<>();
  private final Map<String, Handler> handlers = new LinkedHashMap<>();

  /**
   * Adds an event type.
   *
   * @param type a record annotated {@link BridgeEvent}
   * @return the event
   */
  public synchronized Event addEvent(Class<?> type) {
    Event known = events.get(type);
    if (known != null) {
      return known;
    }
    BridgeEvent annotation = type.getAnnotation(BridgeEvent.class);
    if (annotation == null) {
      throw new IllegalArgumentException(type.getName() + " is not an event: annotate it with @BridgeEvent");
    }
    for (Event other : events.values()) {
      if (other.name().equals(annotation.name())) {
        throw new IllegalArgumentException("two events named '" + annotation.name() + "': " + other.type().getName()
            + " and " + type.getName());
      }
    }
    Event event = new Event(annotation.name(), annotation.description(), type, example(type, new HashSet<>()));
    events.put(type, event);
    return event;
  }

  /**
   * Adds every {@link BridgeHandler} method of an object.
   *
   * @param target the object
   * @return how many handlers it had
   */
  public synchronized int addHandlers(Object target) {
    int found = 0;
    for (Method method : handlerMethods(target.getClass())) {
      BridgeHandler annotation = method.getAnnotation(BridgeHandler.class);
      if (handlers.containsKey(annotation.name())) {
        throw new IllegalArgumentException("two handlers named '" + annotation.name() + "'");
      }
      int requestIndex = -1;
      int contextIndex = -1;
      Type requestType = null;
      Type[] types = method.getGenericParameterTypes();
      for (int i = 0; i < types.length; i++) {
        if (types[i] == BridgeContext.class) {
          contextIndex = i;
        } else if (requestIndex < 0) {
          requestIndex = i;
          requestType = types[i];
        } else {
          throw new IllegalArgumentException("the handler " + method.getName() + " takes more than one request "
              + "parameter; a handler takes at most a request and a BridgeContext");
        }
      }
      method.setAccessible(true);
      JsonNode example = requestType == null ? NullNode.getInstance() : example(requestType, new HashSet<>());
      handlers.put(annotation.name(), new Handler(annotation.name(), annotation.description(), target, method,
          requestType, requestIndex, contextIndex, example));
      found++;
    }
    return found;
  }

  /**
   * The public {@link BridgeHandler} methods of a class and its superclasses, so that a subclass made by a proxy
   * library (which does not copy annotations) still shows its handlers. A method overridden lower down is found once.
   */
  private static List<Method> handlerMethods(Class<?> type) {
    List<Method> methods = new ArrayList<>();
    Set<String> signatures = new HashSet<>();
    for (Class<?> c = type; c != null && c != Object.class; c = c.getSuperclass()) {
      for (Method method : c.getDeclaredMethods()) {
        if (method.isAnnotationPresent(BridgeHandler.class) && Modifier.isPublic(method.getModifiers())
            && !Modifier.isStatic(method.getModifiers())
            && signatures.add(method.getName() + java.util.Arrays.toString(method.getParameterTypes()))) {
          methods.add(method);
        }
      }
    }
    return methods;
  }

  /**
   * The event a record belongs to, adding its type if it was not declared yet.
   *
   * @param type the record's class
   * @return the event
   */
  public Event event(Class<?> type) {
    return addEvent(type);
  }

  /**
   * The handler of a name.
   *
   * @param name the name
   * @return the handler, or null if nothing here takes the name
   */
  public synchronized Handler handler(String name) {
    return handlers.get(name);
  }

  /** {@return the offers: handlers as what this side takes, events as what it sends} */
  public synchronized Frame.Offers offers() {
    List<Frame.Take> takes = new ArrayList<>();
    for (Handler handler : handlers.values()) {
      takes.add(new Frame.Take(handler.name, handler.description, handler.answers(), handler.example));
    }
    List<Frame.Send> sends = new ArrayList<>();
    for (Event event : events.values()) {
      sends.add(new Frame.Send(event.name(), event.description(), event.example()));
    }
    return new Frame.Offers(takes, sends);
  }

  /**
   * Builds an example JSON value for a type: text for strings, zero for numbers, a fixed instant for times, one element
   * for lists, the first constant of an enum, and records field by field.
   *
   * @param type the type
   * @param seen record types already being built (for recursive types)
   * @return the example
   */
  static JsonNode example(Type type, Set<Class<?>> seen) {
    if (type instanceof ParameterizedType parameterized) {
      Class<?> raw = (Class<?>) parameterized.getRawType();
      Type[] args = parameterized.getActualTypeArguments();
      if (Collection.class.isAssignableFrom(raw)) {
        ArrayNode array = NODES.arrayNode();
        array.add(example(args[0], seen));
        return array;
      }
      if (Map.class.isAssignableFrom(raw)) {
        ObjectNode object = NODES.objectNode();
        object.set("key", example(args[1], seen));
        return object;
      }
      if (raw == Optional.class) {
        return example(args[0], seen);
      }
      return example(raw, seen);
    }
    if (!(type instanceof Class<?> cls)) {
      return NullNode.getInstance();
    }
    if (cls == String.class || cls == CharSequence.class) {
      return NODES.stringNode("text");
    }
    if (cls == boolean.class || cls == Boolean.class) {
      return NODES.booleanNode(false);
    }
    if (cls.isPrimitive() || Number.class.isAssignableFrom(cls)) {
      return cls == BigDecimal.class || cls == double.class || cls == float.class || cls == Double.class
          || cls == Float.class ? NODES.numberNode(BigDecimal.ZERO)
          : cls == BigInteger.class ? NODES.numberNode(BigInteger.ZERO) : NODES.numberNode(0);
    }
    if (cls == Instant.class || cls == OffsetDateTime.class || cls == ZonedDateTime.class) {
      return NODES.stringNode("2026-01-01T09:00:00Z");
    }
    if (cls == LocalDateTime.class) {
      return NODES.stringNode("2026-01-01T09:00:00");
    }
    if (cls == LocalDate.class) {
      return NODES.stringNode("2026-01-01");
    }
    if (cls == LocalTime.class) {
      return NODES.stringNode("09:00:00");
    }
    if (cls == Duration.class) {
      return NODES.stringNode("PT1M");
    }
    if (cls == UUID.class) {
      return NODES.stringNode("00000000-0000-0000-0000-000000000000");
    }
    if (cls == URI.class) {
      return NODES.stringNode("https://example.com/");
    }
    if (cls.isEnum()) {
      Object[] constants = cls.getEnumConstants();
      return constants.length == 0 ? NullNode.getInstance() : NODES.stringNode(((Enum<?>) constants[0]).name());
    }
    if (cls.isArray()) {
      ArrayNode array = NODES.arrayNode();
      array.add(example(cls.getComponentType(), seen));
      return array;
    }
    if (cls.isRecord() && seen.add(cls)) {
      ObjectNode object = NODES.objectNode();
      for (RecordComponent component : cls.getRecordComponents()) {
        object.set(component.getName(), example(component.getGenericType(), seen));
      }
      seen.remove(cls);
      return object;
    }
    return NullNode.getInstance();
  }
}
