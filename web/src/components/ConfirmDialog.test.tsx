import { fireEvent, render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';
import { t } from '../i18n';
import { ConfirmDialog } from './ConfirmDialog';

describe('ConfirmDialog', () => {
  it('focuses Cancel first and confirms when asked', async () => {
    const user = userEvent.setup();
    const onConfirm = vi.fn();
    render(
      <ConfirmDialog title="Revoke API key" danger onConfirm={onConfirm} onCancel={() => {}}>
        <p>prefix gl_prod_abcd…</p>
      </ConfirmDialog>,
    );

    const cancel = screen.getByRole('button', { name: t('Cancel') });
    expect(cancel).toHaveFocus();
    expect(screen.getByRole('dialog', { name: 'Revoke API key' })).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: t('Apply') }));
    expect(onConfirm).toHaveBeenCalledTimes(1);
  });

  it('cancels on Escape and keeps Tab focus inside the dialog', () => {
    const onCancel = vi.fn();
    render(
      <ConfirmDialog title="Confirm" onConfirm={() => {}} onCancel={onCancel}>
        <p>body</p>
      </ConfirmDialog>,
    );

    const dialog = screen.getByRole('dialog', { name: 'Confirm' });
    fireEvent.keyDown(dialog, { key: 'Escape' });
    expect(onCancel).toHaveBeenCalledTimes(1);

    const confirm = screen.getByRole('button', { name: t('Apply') });
    confirm.focus();
    fireEvent.keyDown(dialog, { key: 'Tab' });
    expect(screen.getByRole('button', { name: t('Cancel') })).toHaveFocus();
  });
});
