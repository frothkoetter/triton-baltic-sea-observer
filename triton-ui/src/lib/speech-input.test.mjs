import assert from "node:assert/strict";
import test from "node:test";
import { speechErrorMessageDe, transcriptsFromResultEvent } from "./speech-input-core.mjs";

test("transcriptsFromResultEvent splits final and interim", () => {
  const event = {
    resultIndex: 0,
    results: {
      length: 2,
      0: { isFinal: true, 0: { transcript: "Hello " } },
      1: { isFinal: false, 0: { transcript: "world" } },
    },
  };
  const out = transcriptsFromResultEvent(event);
  assert.equal(out.finalPart, "Hello ");
  assert.equal(out.interimPart, "world");
});

test("speechErrorMessageDe maps not-allowed", () => {
  assert.match(speechErrorMessageDe("not-allowed"), /Mikrofon/);
  assert.equal(speechErrorMessageDe("aborted"), "");
});