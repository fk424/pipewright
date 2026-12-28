import { onBeforeUnmount, onMounted } from 'vue'

/**
 * useEscapeKey — 全局 Escape 关闭浮层。
 *
 * 用 window 冒泡阶段监听(而非 scrim 上的 @keydown.esc),这样无论焦点是否
 * 落在浮层内部,Esc 都能可靠关闭。守卫规则:
 *   - event.defaultPrevented:嵌套下拉(AppSelect/CredentialSelect)已用
 *     preventDefault 消费 Esc 时,不再关闭外层浮层;
 *   - 内层浮层(如 CopyTextDialog)已 stopPropagation,事件不会冒泡到 window,
 *     自然也只会关内层;
 *   - 这里**不**调用 preventDefault,避免把 defaultPrevented 置真而拦掉其它
 *     已注册的 useEscapeKey 监听器(同一组件多个浮层、或跨组件同时挂载时,
 *     每个监听器都要有机会执行自己的关闭判断)。一个组件内有多个互斥浮层时,
 *     应合并为一次调用,内部用 if/else 依打开状态分派。
 */
export function useEscapeKey(onEscape: () => void): void {
  function handler(event: KeyboardEvent): void {
    if (event.key !== 'Escape' || event.defaultPrevented) return
    onEscape()
  }
  onMounted(() => window.addEventListener('keydown', handler))
  onBeforeUnmount(() => window.removeEventListener('keydown', handler))
}
