import { AsyncLocalStorage } from "node:async_hooks";

const store = new AsyncLocalStorage();

export function runWithRequestSession(session, fn) {
  return store.run(session, fn);
}

export function getRequestSession() {
  return store.getStore() ?? null;
}

export function getRequestSessionUser() {
  return getRequestSession()?.sessionUser ?? null;
}