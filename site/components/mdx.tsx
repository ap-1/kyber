import { AgentPrompt as BaseAgentPrompt, docsMdxComponents } from 'darjeeling/components';
import type { MDXComponents } from 'mdx/types';
import type { ComponentPropsWithoutRef, ReactNode } from 'react';
import {
  ArchitectureDiagram,
  DeltaBenchChart,
  DeltaPathDiagram,
  Fn,
  Footnote,
  Footnotes,
  MatcherScaleChart,
  NetworkBytesChart,
  RelatedWorkTable,
} from './how-it-works-charts';
import { LinkCard, LinkCards } from './link-cards';

function AgentPrompt({ children, title = 'Set up Kyber with a coding agent' }: { children: ReactNode; title?: string }) {
  return <BaseAgentPrompt title={title}>{children}</BaseAgentPrompt>;
}

/** Inline code longer than this may wrap on a phone (`kd-code-long` in app/global.css); shorter code
    fits a phone's line, so it stays whole as everywhere else. */
const LONG_INLINE_CODE = 24;

/** Inline code (a string child; a highlighted block's code holds elements) is tagged when it is long. */
function Code(props: ComponentPropsWithoutRef<'code'>) {
  if (typeof props.children !== 'string' || props.children.length <= LONG_INLINE_CODE) return <code {...props} />;
  return <code {...props} className={props.className ? `${props.className} kd-code-long` : 'kd-code-long'} />;
}

export function getMDXComponents(components?: MDXComponents): MDXComponents {
  return docsMdxComponents({
    code: Code,
    AgentPrompt,
    LinkCards,
    LinkCard,
    ArchitectureDiagram,
    DeltaBenchChart,
    DeltaPathDiagram,
    Fn,
    Footnote,
    Footnotes,
    MatcherScaleChart,
    NetworkBytesChart,
    RelatedWorkTable,
    ...components,
  });
}
