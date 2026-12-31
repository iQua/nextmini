import type { ReactNode } from 'react';

/**
 * A drawing of `public/images` with its caption: `<Figure name="packet-path" width={1000} height={446} alt="…">What to
 * see.</Figure>`. The name stands for two files, `-light.svg` and `-dark.svg`. On a narrow screen the drawing keeps a
 * readable size and scrolls sideways.
 */
export function Figure({
  name,
  width,
  height,
  alt,
  children,
}: {
  name: string;
  width: number;
  height: number;
  alt: string;
  children: ReactNode;
}) {
  const image = (theme: 'light' | 'dark', look: string) => (
    <img
      src={`/images/${name}-${theme}.svg`}
      alt={alt}
      width={width}
      height={height}
      loading="lazy"
      className={`my-0! mx-auto h-auto w-full min-w-[34rem] ${look}`}
      style={{ maxWidth: width }}
    />
  );

  return (
    <figure className="my-6">
      <div className="overflow-x-auto">
        {image('light', 'block dark:hidden')}
        {image('dark', 'hidden dark:block')}
      </div>
      <figcaption className="mt-2 text-center text-sm text-fd-muted-foreground">{children}</figcaption>
    </figure>
  );
}
