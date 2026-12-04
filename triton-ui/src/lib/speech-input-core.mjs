/** @param {import('./speech-input.ts').SpeechRecognitionEventLike} event */
export function transcriptsFromResultEvent(event) {
  let finalPart = "";
  let interimPart = "";
  for (let i = event.resultIndex; i < event.results.length; i++) {
    const piece = event.results[i][0]?.transcript ?? "";
    if (event.results[i].isFinal) finalPart += piece;
    else interimPart += piece;
  }
  return { finalPart, interimPart };
}

export function speechErrorMessageDe(error) {
  switch (error) {
    case "not-allowed":
    case "service-not-allowed":
      return "Mikrofon-Zugriff verweigert — in den Browser-Einstellungen erlauben.";
    case "no-speech":
      return "Keine Sprache erkannt — bitte erneut versuchen.";
    case "audio-capture":
      return "Kein Mikrofon gefunden.";
    case "network":
      return "Spracherkennung benötigt eine Netzwerkverbindung (Browser-Dienst).";
    case "aborted":
      return "";
    default:
      return `Spracherkennung fehlgeschlagen (${error}).`;
  }
}