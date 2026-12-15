import { AgentPrompt as BaseAgentPrompt, docsMdxComponents } from 'docs-kit/components';
import type { MDXComponents } from 'mdx/types';
import type { ComponentPropsWithoutRef, ReactNode } from 'react';
import { Heading } from './heading';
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
    ArchitectureDiagram,
    DeltaBenchChart,
    DeltaPathDiagram,
    Fn,
    Footnote,
    Footnotes,
    MatcherScaleChart,
    NetworkBytesChart,
    RelatedWorkTable,
    h2: (props: ComponentPropsWithoutRef<'h2'>) => <Heading as="h2" {...props} />,
    h3: (props: ComponentPropsWithoutRef<'h3'>) => <Heading as="h3" {...props} />,
    h4: (props: ComponentPropsWithoutRef<'h4'>) => <Heading as="h4" {...props} />,
    ...components,
  });
}
