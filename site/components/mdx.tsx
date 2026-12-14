import { AgentPrompt as BaseAgentPrompt, docsMdxComponents } from 'docs-kit/components';
import type { MDXComponents } from 'mdx/types';
import type { ReactNode } from 'react';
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

export function getMDXComponents(components?: MDXComponents): MDXComponents {
  return docsMdxComponents({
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
    ...components,
  });
}
