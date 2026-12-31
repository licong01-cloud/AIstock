import { useCallback, useLayoutEffect, useRef } from "react";

// Each call owns one channel. Invalidate before abort, even when fetch ignores the signal.
export function useLatestRead(key: string) {
  const channel = useRef({
    generation: 0,
    sequence: 0,
    mounted: false,
    key,
    controller: null as AbortController | null,
  });

  const invalidate = useCallback(() => {
    const state = channel.current;
    state.sequence++;
    const previous = state.controller;
    state.controller = null;
    previous?.abort();
  }, []);

  useLayoutEffect(() => {
    const state = channel.current;
    state.key = key;
    state.mounted = true;
    state.generation++;
    return () => {
      state.mounted = false;
      invalidate();
    };
  }, [key, invalidate]);

  const begin = useCallback(() => {
    const state = channel.current;
    if (!state.mounted || state.key !== key) return;
    invalidate();
    const { generation, sequence } = state;
    const controller = new AbortController();
    state.controller = controller;
    return {
      signal: controller.signal,
      current: () =>
        state.mounted && state.generation === generation && state.key === key &&
        state.sequence === sequence && state.controller === controller && !controller.signal.aborted,
    };
  }, [key, invalidate]);

  return { begin, invalidate };
}

// A mutation may finish after a filter or page change. Refresh the committed view.
export function useLiveRefresh(read: () => Promise<void>) {
  const latest = useRef<typeof read | null>(null);
  useLayoutEffect(() => {
    latest.current = read;
    return () => {
      latest.current = null;
    };
  }, [read]);
  return useCallback(() => latest.current?.(), []);
}
