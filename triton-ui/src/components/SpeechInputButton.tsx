import { useCallback, useEffect, useRef, useState } from "react";
import {
  getSpeechRecognitionCtor,
  speechErrorMessageDe,
  speechRecognitionSupported,
  transcriptsFromResultEvent,
  type SpeechRecognitionLike,
} from "../lib/speech-input";

type Props = {
  disabled?: boolean;
  lang?: string;
  /** Text in the compose field when dictation starts (prefix for this session). */
  getBaseText: () => string;
  setText: (value: string) => void;
  onError?: (message: string) => void;
  title?: string;
};

function joinBaseAndSpoken(base: string, spoken: string): string {
  const b = base.trim();
  const s = spoken.trim();
  if (!s) return b;
  if (!b) return s;
  return `${b} ${s}`;
}

export function SpeechInputButton({
  disabled,
  lang = "de-DE",
  getBaseText,
  setText,
  onError,
  title,
}: Props) {
  const supported = speechRecognitionSupported();
  const [listening, setListening] = useState(false);
  const recognitionRef = useRef<SpeechRecognitionLike | null>(null);
  const sessionBaseRef = useRef("");
  const finalizedRef = useRef("");

  const stopListening = useCallback(() => {
    recognitionRef.current?.stop();
    recognitionRef.current = null;
    setListening(false);
  }, []);

  useEffect(() => {
    return () => {
      recognitionRef.current?.abort();
      recognitionRef.current = null;
    };
  }, []);

  const toggle = useCallback(() => {
    if (disabled) return;
    if (!supported) {
      onError?.(
        "Spracheingabe wird in diesem Browser nicht unterstützt (Chrome/Edge empfohlen)."
      );
      return;
    }
    if (listening) {
      stopListening();
      return;
    }

    const Ctor = getSpeechRecognitionCtor();
    if (!Ctor) return;

    sessionBaseRef.current = getBaseText();
    finalizedRef.current = "";

    const recognition = new Ctor();
    recognition.lang = lang;
    recognition.continuous = true;
    recognition.interimResults = true;
    recognition.maxAlternatives = 1;

    recognition.onstart = () => setListening(true);

    recognition.onresult = (event) => {
      const { finalPart, interimPart } = transcriptsFromResultEvent(event);
      if (finalPart) finalizedRef.current += finalPart;
      const spoken = finalizedRef.current + interimPart;
      setText(joinBaseAndSpoken(sessionBaseRef.current, spoken));
    };

    recognition.onerror = (ev) => {
      const msg = speechErrorMessageDe(ev.error);
      if (msg) onError?.(msg);
      stopListening();
    };

    recognition.onend = () => {
      setListening(false);
      recognitionRef.current = null;
    };

    recognitionRef.current = recognition;
    try {
      recognition.start();
    } catch {
      onError?.("Spracherkennung konnte nicht gestartet werden.");
      stopListening();
    }
  }, [disabled, supported, listening, lang, getBaseText, setText, onError, stopListening]);

  if (!supported) return null;

  const label = listening ? "Mikrofon stoppen" : "Spracheingabe (Diktat)";
  const defaultTitle =
    "Frage diktieren (de-DE) — erneut klicken zum Stoppen · Chrome/Edge";

  return (
    <button
      type="button"
      className={`speech-input-btn${listening ? " speech-input-btn--active" : ""}`}
      disabled={disabled}
      onClick={() => toggle()}
      title={title ?? defaultTitle}
      aria-label={label}
      aria-pressed={listening}
    >
      {listening ? "◼" : "🎤"}
    </button>
  );
}