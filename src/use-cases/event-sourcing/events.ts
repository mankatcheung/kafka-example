export type OrderEventType =
  | "ORDER_PLACED"
  | "ORDER_CONFIRMED"
  | "ORDER_SHIPPED"
  | "ORDER_DELIVERED"
  | "ORDER_CANCELLED";

export interface OrderEvent {
  eventId: string;
  eventType: OrderEventType;
  orderId: string;
  timestamp: string;
  payload: Record<string, unknown>;
}

export interface OrderState {
  orderId: string;
  status: OrderEventType | "UNKNOWN";
  customerId?: string;
  items?: string[];
  total?: number;
  shippingAddress?: string;
  deliveredAt?: string;
  history: string[];
}

// Pure reducer: current state + event → next state (no mutation)
export function applyEvent(state: OrderState, event: OrderEvent): OrderState {
  const entry = `[${event.timestamp}] ${event.eventType}`;
  switch (event.eventType) {
    case "ORDER_PLACED":
      return {
        ...state,
        status: "ORDER_PLACED",
        customerId: event.payload.customerId as string,
        items: event.payload.items as string[],
        total: event.payload.total as number,
        history: [...state.history, entry],
      };
    case "ORDER_CONFIRMED":
      return { ...state, status: "ORDER_CONFIRMED", history: [...state.history, entry] };
    case "ORDER_SHIPPED":
      return {
        ...state,
        status: "ORDER_SHIPPED",
        shippingAddress: event.payload.address as string,
        history: [...state.history, entry],
      };
    case "ORDER_DELIVERED":
      return {
        ...state,
        status: "ORDER_DELIVERED",
        deliveredAt: event.timestamp,
        history: [...state.history, entry],
      };
    case "ORDER_CANCELLED":
      return { ...state, status: "ORDER_CANCELLED", history: [...state.history, entry] };
    default:
      return state;
  }
}
