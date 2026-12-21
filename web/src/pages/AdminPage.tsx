import { useEffect, useMemo, useState } from 'react';
import {
  useApps,
  useCreateApp,
  useIssueKey,
  useRetentionPolicies,
  useRevokeKey,
  useSamplingRules,
  useSaveRetentionPolicies,
  useSaveSamplingRules,
  useUpdateApp,
} from '../api/hooks';
import type {
  ApiKey,
  App,
  CreateKeyResponse,
  Level,
  RetentionPolicy,
  SamplingRule,
} from '../api/types';
import { ApiErrorPanel } from '../components/ApiErrorPanel';
import { ActionButton, Card, Field } from '../components/Form';
import { ConfirmDialog } from '../components/ConfirmDialog';
import { CopyButton } from '../components/CopyButton';
import { EmptyState, LoadingState } from '../components/States';
import { t } from '../i18n';
import {
  LEVELS,
  newRetentionPolicy,
  newSamplingRule,
  quotaBpsFromMb,
  quotaBytesFromGb,
  quotaFromInput,
  validateAppName,
  validateRetentionPolicies,
  validateSamplingRules,
  type QuotaMode,
} from '../lib/adminValidation';
import { formatBytes, formatLocalTime, formatUtcTime, relativeTimeParts } from '../lib/time';

type AdminTab = 'apps' | 'rules' | 'retention';

/** Admin page: apps + keys, sampling rules, retention policies. */
export function AdminPage(): JSX.Element {
  const [tab, setTab] = useState<AdminTab>('apps');
  const tabs: { key: AdminTab; label: string }[] = [
    { key: 'apps', label: t('Applications') },
    { key: 'rules', label: t('Sampling rules') },
    { key: 'retention', label: t('Retention policies') },
  ];
  return (
    <div className="page admin-page">
      <header className="page-header">
        <div className="page-title-block">
          <h1>{t('Admin')}</h1>
          <p className="page-subtitle">{t('apps hint')}</p>
        </div>
      </header>
      <div className="tabs" role="tablist" aria-label={t('Admin')}>
        {tabs.map((item) => (
          <button
            key={item.key}
            type="button"
            role="tab"
            aria-selected={tab === item.key}
            className={`tab ${tab === item.key ? 'active' : ''}`}
            onClick={() => setTab(item.key)}
          >
            {item.label}
          </button>
        ))}
      </div>
      {tab === 'apps' ? <AppsTab /> : null}
      {tab === 'rules' ? <SamplingTab /> : null}
      {tab === 'retention' ? <RetentionTab /> : null}
    </div>
  );
}

function quotaLabel(quota: { daily_bytes: number | null; rate_bps: number | null } | undefined): string {
  if (!quota || (quota.daily_bytes === null && quota.rate_bps === null)) return t('Unlimited');
  const parts: string[] = [];
  if (quota.daily_bytes !== null) parts.push(`${formatBytes(quota.daily_bytes)}/d`);
  if (quota.rate_bps !== null) parts.push(`${formatBytes(quota.rate_bps)}/s`);
  return parts.join(' · ');
}

/** Relative label for the API key "last used" column. */
function lastUsedLabel(tsUs: number | null | undefined): string {
  const parts = relativeTimeParts(tsUs);
  switch (parts.kind) {
    case 'never':
      return t('Never used');
    case 'now':
      return t('Just now');
    case 'minutes':
      return t('{count} minutes ago', { count: parts.count });
    case 'hours':
      return t('{count} hours ago', { count: parts.count });
    case 'days':
      return t('{count} days ago', { count: parts.count });
  }
}

function QuotaModeField({
  id,
  label,
  mode,
  onModeChange,
  value,
  onValueChange,
  unit,
  placeholder,
}: {
  id: string;
  label: string;
  mode: QuotaMode;
  onModeChange: (mode: QuotaMode) => void;
  value: string;
  onValueChange: (value: string) => void;
  unit: string;
  placeholder: string;
}): JSX.Element {
  return (
    <div className="field quota-field" role="group" aria-labelledby={`${id}-label`}>
      <span className="field-label" id={`${id}-label`}>
        {label}
      </span>
      <div className="quota-controls">
        <div className="segmented" role="radiogroup" aria-label={`${label} · ${t('Quota mode')}`}>
          <label className="segmented-option">
            <input
              type="radio"
              name={`${id}-mode`}
              value="unlimited"
              checked={mode === 'unlimited'}
              aria-label={`${label} · ${t('Unlimited')}`}
              onChange={() => onModeChange('unlimited')}
            />
            <span>{t('Unlimited')}</span>
          </label>
          <label className="segmented-option">
            <input
              type="radio"
              name={`${id}-mode`}
              value="limited"
              checked={mode === 'limited'}
              aria-label={`${label} · ${t('Limited')}`}
              onChange={() => onModeChange('limited')}
            />
            <span>{t('Limited')}</span>
          </label>
        </div>
        {mode === 'limited' ? (
          <div className="quota-value">
            <input
              id={id}
              className="input"
              type="number"
              min={0}
              step={0.1}
              value={value}
              onChange={(event) => onValueChange(event.target.value)}
              placeholder={placeholder}
              aria-label={label}
            />
            <span className="muted small">{unit}</span>
          </div>
        ) : null}
      </div>
    </div>
  );
}

function AppsTab(): JSX.Element {
  const appsQuery = useApps();
  const createApp = useCreateApp();
  const updateApp = useUpdateApp();
  const issueKey = useIssueKey();
  const revokeKey = useRevokeKey();

  const [name, setName] = useState('');
  const [dailyGb, setDailyGb] = useState('');
  const [rateMb, setRateMb] = useState('');
  const [dailyMode, setDailyMode] = useState<QuotaMode>('unlimited');
  const [rateMode, setRateMode] = useState<QuotaMode>('unlimited');
  const [selectedAppId, setSelectedAppId] = useState<string | null>(null);
  const [issued, setIssued] = useState<CreateKeyResponse | null>(null);
  const [pendingRevoke, setPendingRevoke] = useState<ApiKey | null>(null);
  const [pendingDisable, setPendingDisable] = useState<App | null>(null);
  const [formError, setFormError] = useState<string | null>(null);
  const [notice, setNotice] = useState<string | null>(null);

  const apps = appsQuery.data?.items ?? [];
  const selected = apps.find((app) => app.id === selectedAppId) ?? apps[0] ?? null;

  const create = (): void => {
    setFormError(null);
    setNotice(null);
    const nameError = validateAppName(name);
    if (nameError) {
      setFormError(t(nameError));
      return;
    }
    const daily = quotaFromInput(dailyMode, dailyGb, quotaBytesFromGb);
    const rate = quotaFromInput(rateMode, rateMb, quotaBpsFromMb);
    const quotaError = daily.error ?? rate.error;
    if (quotaError) {
      setFormError(t(quotaError));
      return;
    }
    createApp.mutate(
      { name: name.trim(), quota: { daily_bytes: daily.value, rate_bps: rate.value } },
      {
        onSuccess: (app) => {
          setNotice(t('Created app {name}', { name: app.name }));
          setName('');
          setDailyGb('');
          setRateMb('');
          setDailyMode('unlimited');
          setRateMode('unlimited');
          setSelectedAppId(app.id);
        },
      },
    );
  };

  const activeKeys = useMemo(
    () => (selected?.keys ?? []).filter((key) => key.status === 'ACTIVE'),
    [selected],
  );

  return (
    <div className="admin-tab">
      <Card title={t('Create app')}>
        <div className="form-grid">
          <Field label={t('App name')} htmlFor="app-name">
            <input
              id="app-name"
              className="input"
              value={name}
              onChange={(event) => setName(event.target.value)}
              placeholder="acme-mall"
            />
          </Field>
          <QuotaModeField
            id="app-daily"
            label={t('Daily bytes')}
            mode={dailyMode}
            onModeChange={setDailyMode}
            value={dailyGb}
            onValueChange={setDailyGb}
            unit="GB / day"
            placeholder="5"
          />
          <QuotaModeField
            id="app-rate"
            label={t('Rate (bytes/s)')}
            mode={rateMode}
            onModeChange={setRateMode}
            value={rateMb}
            onValueChange={setRateMb}
            unit="MB / s"
            placeholder="2"
          />
          <div className="form-actions">
            <ActionButton variant="primary" onClick={create} disabled={createApp.isPending}>
              {createApp.isPending ? t('Saving...') : t('Create app')}
            </ActionButton>
          </div>
        </div>
        {formError ? (
          <p className="inline-error" role="alert">
            {formError}
          </p>
        ) : null}
        {notice ? (
          <p className="inline-success" role="status">
            {notice}
          </p>
        ) : null}
        {createApp.error ? <ApiErrorPanel error={createApp.error} /> : null}
      </Card>

      {appsQuery.isLoading ? <LoadingState /> : null}
      {appsQuery.error ? <ApiErrorPanel error={appsQuery.error} onRetry={() => void appsQuery.refetch()} /> : null}

      {appsQuery.data ? (
        <div className="table-wrap">
          <table className="data-table apps-table">
            <thead>
              <tr>
                <th scope="col">{t('Name')}</th>
                <th scope="col">{t('Status')}</th>
                <th scope="col">{t('Quota')}</th>
                <th scope="col">{t('Keys')}</th>
                <th scope="col">{t('Created')}</th>
                <th scope="col" />
              </tr>
            </thead>
            <tbody>
              {apps.map((app) => (
                <tr
                  key={app.id}
                  className={`clickable-row ${selected?.id === app.id ? 'selected-row' : ''}`}
                  onClick={() => setSelectedAppId(app.id)}
                >
                  <td className="mono">{app.name}</td>
                  <td>
                    <span className={`status-chip status-${app.status === 'ACTIVE' ? 'ok' : 'unset'}`}>
                      {app.status === 'ACTIVE' ? t('Active') : t('Disabled')}
                    </span>
                  </td>
                  <td>{quotaLabel(app.quota)}</td>
                  <td>
                    {app.keys.filter((key) => key.status === 'ACTIVE').length} / {app.keys.length}
                  </td>
                  <td title={formatUtcTime(app.created_us)}>{formatLocalTime(app.created_us)}</td>
                  <td>
                    <button
                      type="button"
                      className="link-button"
                      onClick={(event) => {
                        event.stopPropagation();
                        if (app.status === 'ACTIVE') {
                          setPendingDisable(app);
                        } else {
                          updateApp.mutate({ id: app.id, status: 'ACTIVE' });
                        }
                      }}
                    >
                      {app.status === 'ACTIVE' ? t('Disable') : t('Enable')}
                    </button>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      ) : null}

      {updateApp.error ? <ApiErrorPanel error={updateApp.error} /> : null}

      {selected ? (
        <Card
          title={`${t('API keys')} · ${selected.name}`}
          subtitle={t('keys hint')}
          actions={
            <ActionButton
              variant="primary"
              onClick={() => issueKey.mutate(selected.id, { onSuccess: (data) => setIssued(data) })}
              disabled={issueKey.isPending || activeKeys.length >= 5}
            >
              {t('Issue key')}
            </ActionButton>
          }
        >
          {selected.keys.length === 0 ? (
            <EmptyState title={t('No data')} />
          ) : (
            <table className="data-table keys-table">
              <thead>
                <tr>
                  <th scope="col">{t('Prefix')}</th>
                  <th scope="col">{t('Status')}</th>
                  <th scope="col">{t('Created')}</th>
                  <th scope="col">{t('Last used')}</th>
                  <th scope="col" />
                </tr>
              </thead>
              <tbody>
                {selected.keys.map((key) => (
                  <tr key={key.id}>
                    <td className="mono">{key.prefix}…</td>
                    <td>
                      <span className={`status-chip status-${key.status === 'ACTIVE' ? 'ok' : 'error'}`}>
                        {key.status === 'ACTIVE' ? t('Active') : t('Revoked')}
                      </span>
                    </td>
                    <td>{formatLocalTime(key.created_us)}</td>
                    <td
                      title={
                        key.last_used_us
                          ? `${formatLocalTime(key.last_used_us)} · ${formatUtcTime(key.last_used_us)}`
                          : t('Never used')
                      }
                    >
                      {lastUsedLabel(key.last_used_us)}
                    </td>
                    <td>
                      {key.status === 'ACTIVE' ? (
                        <button
                          type="button"
                          className="link-button danger"
                          onClick={() => setPendingRevoke(key)}
                        >
                          {t('Revoke')}
                        </button>
                      ) : null}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          )}
          {issueKey.error ? <ApiErrorPanel error={issueKey.error} /> : null}
          {revokeKey.error ? <ApiErrorPanel error={revokeKey.error} /> : null}
        </Card>
      ) : null}

      {pendingRevoke && selected ? (
        <ConfirmDialog
          title={t('Revoke API key')}
          confirmLabel={t('Confirm revoke')}
          danger
          busy={revokeKey.isPending}
          onCancel={() => setPendingRevoke(null)}
          onConfirm={() => {
            const key = pendingRevoke;
            revokeKey.mutate(
              { appId: selected.id, keyId: key.id },
              {
                onSuccess: () => {
                  setPendingRevoke(null);
                  setNotice(t('Revoked key {prefix}', { prefix: key.prefix }));
                },
              },
            );
          }}
        >
          <p>
            {t('Prefix')}: <code className="mono">{pendingRevoke.prefix}…</code>
          </p>
          <p className="inline-error" role="alert">
            {t('Revoking is irreversible')}
          </p>
        </ConfirmDialog>
      ) : null}

      {pendingDisable ? (
        <ConfirmDialog
          title={t('Disable app {name}', { name: pendingDisable.name })}
          confirmLabel={t('Confirm disable')}
          danger
          busy={updateApp.isPending}
          onCancel={() => setPendingDisable(null)}
          onConfirm={() => {
            const app = pendingDisable;
            updateApp.mutate(
              { id: app.id, status: 'DISABLED' },
              {
                onSuccess: () => {
                  setPendingDisable(null);
                  setNotice(t('Disabled app {name}', { name: app.name }));
                },
              },
            );
          }}
        >
          <p>{t('Disabling an app immediately invalidates all of its API keys.')}</p>
        </ConfirmDialog>
      ) : null}

      {issued ? (
        <div className="modal-backdrop" role="presentation">
          <div className="modal" role="dialog" aria-modal="true" aria-label={t('New API key')}>
            <h2>{t('New API key')}</h2>
            <p className="banner banner-warn" role="alert">
              {t('Shown only once, copy it now.')}
            </p>
            <div className="plaintext-key">
              <code>{issued.plaintext}</code>
              <CopyButton value={issued.plaintext} />
            </div>
            <p className="muted small">
              {t('Prefix')}: <code>{issued.key.prefix}</code>
            </p>
            <ActionButton variant="primary" onClick={() => setIssued(null)}>
              {t('Close')}
            </ActionButton>
          </div>
        </div>
      ) : null}
    </div>
  );
}

function SamplingTab(): JSX.Element {
  const appsQuery = useApps();
  const apps = appsQuery.data?.items ?? [];
  const [appId, setAppId] = useState('');
  const effectiveAppId = appId || apps[0]?.id || '';
  const rulesQuery = useSamplingRules(effectiveAppId || null);
  const save = useSaveSamplingRules();

  const [draft, setDraft] = useState<SamplingRule[]>([]);
  const [submitted, setSubmitted] = useState(false);
  const [notice, setNotice] = useState<string | null>(null);

  useEffect(() => {
    // Switching applications must never leave the previous app's draft rules
    // on screen (or allow saving them under the new app).
    setDraft([]);
    setSubmitted(false);
    setNotice(null);
  }, [effectiveAppId]);

  useEffect(() => {
    if (rulesQuery.data) {
      setDraft(rulesQuery.data.rules);
      setSubmitted(false);
    }
  }, [rulesQuery.data]);

  const violations = useMemo(() => validateSamplingRules(draft), [draft]);
  const violationsByIndex = useMemo(() => {
    const map = new Map<number, string[]>();
    for (const violation of violations) {
      const list = map.get(violation.index) ?? [];
      list.push(t(violation.message));
      map.set(violation.index, list);
    }
    return map;
  }, [violations]);

  const updateRule = (index: number, patch: Partial<SamplingRule>): void => {
    setDraft((current) => current.map((rule, position) => (position === index ? { ...rule, ...patch } : rule)));
  };

  const addRule = (): void => {
    const nextPriority = draft.reduce((max, rule) => Math.max(max, rule.priority), 0) + 10;
    setDraft((current) => [...current, newSamplingRule(nextPriority)]);
  };

  const saveRules = (): void => {
    setSubmitted(true);
    setNotice(null);
    if (!effectiveAppId || violations.length > 0) return;
    save.mutate(
      { appId: effectiveAppId, rules: draft },
      { onSuccess: () => setNotice(t('Rules saved')) },
    );
  };

  if (appsQuery.error) {
    return (
      <div className="admin-tab">
        <Card title={t('Sampling rules')} subtitle={t('rules hint')}>
          <ApiErrorPanel error={appsQuery.error} onRetry={() => void appsQuery.refetch()} />
        </Card>
      </div>
    );
  }

  const rulesLoading =
    appsQuery.isLoading ||
    appsQuery.isFetching ||
    rulesQuery.isLoading ||
    rulesQuery.isFetching;
  const saveDisabled =
    save.isPending || !effectiveAppId || rulesLoading || Boolean(rulesQuery.error);

  return (
    <div className="admin-tab">
      <Card
        title={t('Sampling rules')}
        subtitle={t('rules hint')}
        actions={
          <div className="inline-controls">
            <label className="field-label" htmlFor="rules-app">
              {t('App')}
            </label>
            <select
              id="rules-app"
              className="select"
              value={effectiveAppId}
              onChange={(event) => setAppId(event.target.value)}
            >
              {apps.map((app) => (
                <option key={app.id} value={app.id}>
                  {app.name}
                </option>
              ))}
            </select>
            <ActionButton variant="secondary" onClick={addRule}>
              {t('Add rule')}
            </ActionButton>
            <ActionButton
              variant="primary"
              onClick={saveRules}
              disabled={saveDisabled}
            >
              {save.isPending ? t('Saving...') : t('Save rules')}
            </ActionButton>
          </div>
        }
      >
        {appsQuery.isLoading || rulesQuery.isLoading ? <LoadingState /> : null}
        {rulesQuery.error ? (
          <ApiErrorPanel error={rulesQuery.error} onRetry={() => void rulesQuery.refetch()} />
        ) : null}
        {draft.length === 0 && rulesQuery.data ? <EmptyState title={t('No rules yet')} /> : null}
        {draft.length > 0 ? (
          <table className="data-table rules-table">
            <thead>
              <tr>
                <th scope="col">{t('Priority')}</th>
                <th scope="col">{t('Service')}</th>
                <th scope="col">{t('Level range')}</th>
                <th scope="col">{t('Action')}</th>
                <th scope="col">{t('Ratio (ppm)')}</th>
                <th scope="col" />
              </tr>
            </thead>
            <tbody>
              {draft.map((rule, index) => (
                <tr key={rule.id ?? index}>
                  <td>
                    <input
                      className="input input-narrow"
                      type="number"
                      min={0}
                      aria-label={`${t('Priority')} ${index + 1}`}
                      value={rule.priority}
                      onChange={(event) => updateRule(index, { priority: Number(event.target.value) })}
                    />
                  </td>
                  <td>
                    <input
                      className="input"
                      aria-label={`${t('Service')} ${index + 1}`}
                      value={rule.service ?? ''}
                      placeholder={t('All services')}
                      onChange={(event) =>
                        updateRule(index, { service: event.target.value || undefined })
                      }
                    />
                  </td>
                  <td>
                    <div className="inline-controls">
                      <select
                        className="select"
                        aria-label={`${t('From')} ${t('Level')} ${index + 1}`}
                        value={rule.level_range.min}
                        onChange={(event) =>
                          updateRule(index, {
                            level_range: { ...rule.level_range, min: event.target.value as Level },
                          })
                        }
                      >
                        {LEVELS.map((level) => (
                          <option key={level} value={level}>
                            {level}
                          </option>
                        ))}
                      </select>
                      <select
                        className="select"
                        aria-label={`${t('To')} ${t('Level')} ${index + 1}`}
                        value={rule.level_range.max}
                        onChange={(event) =>
                          updateRule(index, {
                            level_range: { ...rule.level_range, max: event.target.value as Level },
                          })
                        }
                      >
                        {LEVELS.map((level) => (
                          <option key={level} value={level}>
                            {level}
                          </option>
                        ))}
                      </select>
                    </div>
                  </td>
                  <td>
                    <select
                      className="select"
                      aria-label={`${t('Action')} ${index + 1}`}
                      value={rule.action}
                      onChange={(event) =>
                        updateRule(index, { action: event.target.value as SamplingRule['action'] })
                      }
                    >
                      <option value="KEEP">{t('Keep')}</option>
                      <option value="DROP">{t('Drop')}</option>
                      <option value="SAMPLE">{t('Sample')}</option>
                    </select>
                  </td>
                  <td>
                    <input
                      className="input input-narrow"
                      type="number"
                      min={1}
                      max={999999}
                      aria-label={`${t('Ratio (ppm)')} ${index + 1}`}
                      value={rule.ratio_ppm ?? ''}
                      disabled={rule.action !== 'SAMPLE'}
                      onChange={(event) => updateRule(index, { ratio_ppm: Number(event.target.value) })}
                    />
                  </td>
                  <td>
                    <button
                      type="button"
                      className="link-button danger"
                      onClick={() => setDraft((current) => current.filter((_, pos) => pos !== index))}
                    >
                      {t('Remove')}
                    </button>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        ) : null}
        {draft.length > 0
          ? draft.map((_rule, index) => {
              const messages = violationsByIndex.get(index);
              if (!messages) return null;
              return (
                <p key={`violation-${index}`} className="inline-error" role="alert">
                  #{index + 1}: {messages.join('; ')}
                </p>
              );
            })
          : null}
        {submitted && violations.length > 0 ? (
          <p className="inline-error" role="alert">
            {t('Validation failed')}
          </p>
        ) : null}
        {notice ? (
          <p className="inline-success" role="status">
            {notice}
          </p>
        ) : null}
        {save.error ? <ApiErrorPanel error={save.error} /> : null}
      </Card>
    </div>
  );
}

function RetentionTab(): JSX.Element {
  const policiesQuery = useRetentionPolicies();
  const save = useSaveRetentionPolicies();
  const [draft, setDraft] = useState<RetentionPolicy[]>([]);
  const [submitted, setSubmitted] = useState(false);
  const [notice, setNotice] = useState<string | null>(null);

  useEffect(() => {
    if (policiesQuery.data) {
      setDraft(policiesQuery.data.items);
      setSubmitted(false);
    }
  }, [policiesQuery.data]);

  const violations = useMemo(() => validateRetentionPolicies(draft), [draft]);

  const updatePolicy = (index: number, patch: Partial<RetentionPolicy>): void => {
    setDraft((current) =>
      current.map((policy, position) => (position === index ? { ...policy, ...patch } : policy)),
    );
  };

  const savePolicies = (): void => {
    setSubmitted(true);
    setNotice(null);
    if (violations.length > 0) return;
    save.mutate(draft, { onSuccess: () => setNotice(t('Policies saved')) });
  };

  return (
    <div className="admin-tab">
      <Card
        title={t('Retention policies')}
        subtitle={t('retention hint')}
        actions={
          <div className="inline-controls">
            <ActionButton
              variant="secondary"
              onClick={() => setDraft((current) => [...current, newRetentionPolicy()])}
            >
              {t('Add policy')}
            </ActionButton>
            <ActionButton variant="primary" onClick={savePolicies} disabled={save.isPending}>
              {save.isPending ? t('Saving...') : t('Save policies')}
            </ActionButton>
          </div>
        }
      >
        {policiesQuery.isLoading ? <LoadingState /> : null}
        {policiesQuery.error ? <ApiErrorPanel error={policiesQuery.error} /> : null}
        {draft.length === 0 && policiesQuery.data ? <EmptyState title={t('No policies')} /> : null}
        {draft.length > 0 ? (
          <table className="data-table retention-table">
            <thead>
              <tr>
                <th scope="col">{t('Scope app')}</th>
                <th scope="col">{t('Scope service')}</th>
                <th scope="col">{t('Hot days')}</th>
                <th scope="col">{t('Cold days')}</th>
                <th scope="col">{t('Hot min level')}</th>
                <th scope="col" />
              </tr>
            </thead>
            <tbody>
              {draft.map((policy, index) => (
                <tr key={policy.id ?? index}>
                  <td>
                    <input
                      className="input"
                      aria-label={`${t('Scope app')} ${index + 1}`}
                      value={policy.scope.app_id ?? ''}
                      placeholder={t('Global')}
                      onChange={(event) =>
                        updatePolicy(index, {
                          scope: { ...policy.scope, app_id: event.target.value || undefined },
                        })
                      }
                    />
                  </td>
                  <td>
                    <input
                      className="input"
                      aria-label={`${t('Scope service')} ${index + 1}`}
                      value={policy.scope.service ?? ''}
                      placeholder={t('All services')}
                      onChange={(event) =>
                        updatePolicy(index, {
                          scope: { ...policy.scope, service: event.target.value || undefined },
                        })
                      }
                    />
                  </td>
                  <td>
                    <input
                      className="input input-narrow"
                      type="number"
                      min={1}
                      aria-label={`${t('Hot days')} ${index + 1}`}
                      value={policy.hot_days}
                      onChange={(event) => updatePolicy(index, { hot_days: Number(event.target.value) })}
                    />
                  </td>
                  <td>
                    <input
                      className="input input-narrow"
                      type="number"
                      min={1}
                      aria-label={`${t('Cold days')} ${index + 1}`}
                      value={policy.cold_days}
                      onChange={(event) => updatePolicy(index, { cold_days: Number(event.target.value) })}
                    />
                  </td>
                  <td>
                    <select
                      className="select"
                      aria-label={`${t('Hot min level')} ${index + 1}`}
                      value={policy.hot_min_level}
                      onChange={(event) =>
                        updatePolicy(index, { hot_min_level: event.target.value as Level })
                      }
                    >
                      {LEVELS.map((level) => (
                        <option key={level} value={level}>
                          {level}
                        </option>
                      ))}
                    </select>
                  </td>
                  <td>
                    <button
                      type="button"
                      className="link-button danger"
                      onClick={() => setDraft((current) => current.filter((_, pos) => pos !== index))}
                    >
                      {t('Remove')}
                    </button>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        ) : null}
        {violations.map((violation) => (
          <p key={`${violation.index}-${violation.field}`} className="inline-error" role="alert">
            #{violation.index + 1}: {t(violation.message)}
          </p>
        ))}
        {submitted && violations.length > 0 ? (
          <p className="inline-error" role="alert">
            {t('Validation failed')}
          </p>
        ) : null}
        {notice ? (
          <p className="inline-success" role="status">
            {notice}
          </p>
        ) : null}
        {save.error ? <ApiErrorPanel error={save.error} /> : null}
      </Card>
    </div>
  );
}
