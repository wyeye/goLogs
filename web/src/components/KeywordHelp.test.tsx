import { fireEvent, render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it } from 'vitest';
import { t } from '../i18n';
import { KeywordHelp } from './KeywordHelp';

describe('KeywordHelp', () => {
  it('opens a popover explaining the q syntax and closes again', async () => {
    const user = userEvent.setup();
    render(<KeywordHelp />);
    const button = screen.getByRole('button', { name: t('Keyword syntax help') });
    expect(button).toHaveAttribute('aria-expanded', 'false');
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument();

    await user.click(button);
    expect(button).toHaveAttribute('aria-expanded', 'true');
    const dialog = screen.getByRole('dialog');
    expect(dialog).toHaveTextContent(t('All tokens must appear (AND).'));
    expect(dialog).toHaveTextContent(t('Phrase: tokens in order, contiguous.'));
    expect(dialog).toHaveTextContent('contains:foo');
    expect(dialog).toHaveTextContent('-keyword');

    await user.click(button);
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
  });

  it('closes on Escape and on outside click', async () => {
    const user = userEvent.setup();
    render(
      <div>
        <KeywordHelp />
        <p>outside</p>
      </div>,
    );
    const button = screen.getByRole('button', { name: t('Keyword syntax help') });

    await user.click(button);
    expect(screen.getByRole('dialog')).toBeInTheDocument();
    await user.keyboard('{Escape}');
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument();

    await user.click(button);
    fireEvent.mouseDown(screen.getByText('outside'));
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
  });
});
