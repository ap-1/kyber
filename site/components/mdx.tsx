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
    h2: (props: ComponentPropsWithoutRef<'h2'>) => <Heading as="h2" {...props} />,
    h3: (props: ComponentPropsWithoutRef<'h3'>) => <Heading as="h3" {...props} />,
    h4: (props: ComponentPropsWithoutRef<'h4'>) => <Heading as="h4" {...props} />,
    ...components,
  });
}
