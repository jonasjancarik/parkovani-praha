import { IconInfoCircle, IconRefresh } from "@tabler/icons-react";


export function LoadingState() {
  return (
    <div className="loading-state" role="status">
      <span />
      Načítám údaje o parkování…
    </div>
  );
}

export function ErrorState({ hasData, onRetry }) {
  return (
    <div className="error-state" role="alert">
      <div>
        <strong>Data se nepodařilo načíst.</strong>
        <span>{hasData ? " Vidíte předchozí výsledky." : " Zkontrolujte připojení."}</span>
      </div>
      <button type="button" className="text-action" onClick={onRetry}>Zkusit znovu</button>
    </div>
  );
}

export function NoResultsState({ onReset }) {
  return (
    <section className="no-results-state" role="status">
      <h2>Pro tento výběr nemáme data</h2>
      <p>Zkuste delší období nebo méně filtrů.</p>
      <button type="button" className="primary-action" onClick={onReset}>
        <IconRefresh size={16} stroke={1.7} aria-hidden="true" />
        Vrátit výchozí filtry
      </button>
    </section>
  );
}

export function CoverageNotice() {
  return (
    <div className="coverage-notice" role="note">
      <IconInfoCircle size={16} stroke={1.6} aria-hidden="true" />
      <span><strong>Pro tento výběr chybějí údaje o oprávněních.</strong> Zobrazujeme jen počty míst.</span>
    </div>
  );
}
