import { describe, expect, it } from 'vitest';
import {
  expandLargePastes,
  findOrphanedLargePastePlaceholders,
  pickReferencedLargePastes,
  readLargePastesMetadata,
  splitLargePasteText,
} from './largePasteMetadata';

const base = '[Pasted 5 chars]';
const second = '[Pasted 5 chars] #2';

describe('largePasteMetadata', () => {
  it('expands same-length placeholders without corrupting the longer one', () => {
    const pastes = { [base]: 'aaaaa', [second]: 'bbbbb' };
    expect(expandLargePastes(`${base} and ${second}`, pastes)).toBe('aaaaa and bbbbb');
    expect(splitLargePasteText(`x${second}`, pastes)).toEqual([
      { kind: 'text', text: 'x' },
      { kind: 'paste', placeholder: second },
    ]);
  });

  it('never rescans an inserted body for placeholders', () => {
    expect(expandLargePastes(base, { [base]: `${second}`, [second]: 'nested' })).toBe(second);
  });

  it('keeps only referenced pastes', () => {
    expect(pickReferencedLargePastes({ [base]: 'deleted', [second]: 'kept' }, second)).toEqual({ [second]: 'kept' });
    expect(pickReferencedLargePastes({ [second]: 'b', '[Other]': 'c' }, `hi ${second}`)).toEqual({ [second]: 'b' });
    expect(pickReferencedLargePastes({ '[Other]': 'c' }, 'hi')).toBeNull();
    expect(pickReferencedLargePastes(undefined, 'hi')).toBeNull();
  });

  it('tolerates missing and malformed metadata from other host versions', () => {
    expect(readLargePastesMetadata(undefined)).toBeNull();
    expect(readLargePastesMetadata({ largePastes: ['x'] })).toBeNull();
    expect(readLargePastesMetadata({ largePastes: { [base]: 1, '': 'x', [second]: 'ok' } })).toEqual({ [second]: 'ok' });
  });

  it('detects orphaned large-paste placeholders across locales while ignoring resolved pastes', () => {
    const en = '[Pasted Content 1200 chars]';
    const zh = '[已粘贴内容 2400 字符] #2';
    const tw = '[已粘貼內容 1500 字符]';
    expect(findOrphanedLargePastePlaceholders(`Check ${en} and ${zh}`, { [en]: 'body' })).toEqual([zh]);
    expect(findOrphanedLargePastePlaceholders(`Check ${tw}`, {})).toEqual([tw]);
    expect(findOrphanedLargePastePlaceholders(`Check ${en}`, { [en]: 'contains [已粘贴内容 2000 字符]' })).toEqual([]);
    expect(findOrphanedLargePastePlaceholders('normal text [not a paste]', {})).toEqual([]);
  });

  it('never lets an unnumbered placeholder prefix-match a numbered sibling with missing body', () => {
    const p1 = '[已粘贴内容 1200 字符]';
    const p2 = '[已粘贴内容 1200 字符] #2';
    expect(expandLargePastes(`${p1} and ${p2}`, { [p1]: 'FIRST' })).toBe(`FIRST and ${p2}`);
    expect(findOrphanedLargePastePlaceholders(`${p1} and ${p2}`, { [p1]: 'FIRST' })).toEqual([p2]);
  });
});
