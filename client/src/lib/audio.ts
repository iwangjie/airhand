// 远程声音的输出：Worker 解码 Opus（audio-decoder.ts）→ AudioWorklet 抖动缓冲（audio-worklet.ts）→ 扬声器。
//
// * 有会话播放声音时共用一个 AudioContext，每个正在播放的会话一个 AudioWorkletNode；
// * 最后一个声音输出关掉时连同 AudioContext 一起关闭：WebKitGTK 只要 AudioContext 还在运行就保持
//   PipeWire 流，会把 t2 DSP 图（pause-on-idle=false）钉在 RUNNING 空转，白吃约半个核；
// * 解码后的 PCM 由 Worker 经 MessageChannel 直接交给音频线程，主线程不经手；
// * 音频线程定期报告"正在播放的是被控端哪一刻的声音"，这里换算成本地时间后交给音画同步（在 Worker 里）。
import type { ControlMessage, WorkletMessage } from "./audio-worklet";
import workletUrl from "./audio-worklet?worker&url";
import { AUDIO_CHANNELS, AUDIO_RATE } from "./media";
import type { JitterStats } from "./jitter";

type Shared = { ctx: AudioContext; ready: Promise<void>; users: number };

let shared: Shared | null = null;

function resume(ctx: AudioContext) {
  if (ctx.state === "suspended") void ctx.resume().catch(() => {});
}

// 自动播放策略：没有用户操作时 AudioContext 可能处于 suspended，在第一次点击/按键时恢复
let resumeHooked = false;
function hookResume() {
  if (resumeHooked) return;
  resumeHooked = true;
  const onGesture = () => {
    if (shared) resume(shared.ctx);
  };
  window.addEventListener("pointerdown", onGesture, { capture: true });
  window.addEventListener("keydown", onGesture, { capture: true });
}

function acquire(): Shared {
  if (shared) {
    shared.users++;
    return shared;
  }
  let ctx: AudioContext;
  try {
    ctx = new AudioContext({ latencyHint: "interactive", sampleRate: AUDIO_RATE });
  } catch {
    ctx = new AudioContext({ latencyHint: "interactive" });
  }
  const entry: Shared = { ctx, ready: ctx.audioWorklet.addModule(workletUrl), users: 1 };
  shared = entry;
  hookResume();
  resume(ctx);
  return entry;
}

function release(entry: Shared) {
  if (--entry.users > 0) return;
  if (shared === entry) shared = null;
  void entry.ctx.close().catch(() => {});
}

export class AudioOutput {
  /** 最近一次统计（约每秒更新） */
  stats: JitterStats | null = null;
  onUnsupported: (() => void) | null = null;
  /** 被控端 `hostUs`（微秒）采集的声音在本地 `localMs`（performance.now() 时基）被听到 */
  onClock: ((hostUs: number, localMs: number, appliedMs: number) => void) | null = null;

  private enabled = false;
  private gen = 0;
  private node: AudioWorkletNode | null = null;
  private ctx: AudioContext | null = null;
  private entry: Shared | null = null;
  /** 把解码那边（Worker）接到音频线程的端口上；null = 停止播放 */
  private readonly attach: (port: MessagePort | null) => void;

  constructor(attach: (port: MessagePort | null) => void) {
    this.attach = attach;
  }

  enable() {
    if (this.enabled) return;
    this.enabled = true;
    const gen = ++this.gen;
    const entry = acquire();
    this.entry = entry;
    void this.start(gen, entry).catch((e) => {
      if (gen !== this.gen) return;
      if (this.entry === entry) {
        this.entry = null;
        release(entry);
      }
      console.warn("can't start audio output", e);
      this.onUnsupported?.();
    });
  }

  private async start(gen: number, entry: Shared) {
    // 主线程只负责 Web Audio，Opus 能力由实际编解码的 Worker 判断。
    await entry.ready;
    if (gen !== this.gen) return;
    const ctx = entry.ctx;
    const node = new AudioWorkletNode(ctx, "airhand-audio", {
      numberOfInputs: 0,
      numberOfOutputs: 1,
      outputChannelCount: [AUDIO_CHANNELS],
      processorOptions: { inputRate: AUDIO_RATE },
    });
    node.port.onmessage = (e: MessageEvent<WorkletMessage>) => {
      if (gen === this.gen) this.onWorklet(e.data);
    };
    node.connect(ctx.destination);
    this.node = node;
    this.ctx = ctx;
    const pipe = new MessageChannel();
    this.post({ type: "port", port: pipe.port2 }, [pipe.port2]);
    this.attach(pipe.port1);
  }

  disable() {
    if (!this.enabled) return;
    this.enabled = false;
    this.gen++;
    if (this.node) {
      this.attach(null);
      this.post({ type: "close" });
      this.node.disconnect();
      this.node = null;
      this.ctx = null;
    }
    if (this.entry) {
      release(this.entry);
      this.entry = null;
    }
    this.stats = null;
  }

  private onWorklet(m: WorkletMessage) {
    if (m.type === "unsupported") {
      this.onUnsupported?.();
    } else if (m.type === "stats") {
      this.stats = m;
    } else if (m.type === "clock" && this.ctx && this.onClock) {
      // 音频上下文时间 → 本地时间：getOutputTimestamp 给出"此刻扬声器正在播放的位置"，已含输出延迟
      const ts = this.ctx.getOutputTimestamp();
      if (!ts.performanceTime || ts.contextTime === undefined) return;
      this.onClock(m.hostUs, ts.performanceTime + (m.ctxTime - ts.contextTime) * 1000, m.appliedMs);
    }
  }

  private post(m: ControlMessage, transfer: Transferable[] = []) {
    this.node?.port.postMessage(m, transfer);
  }
}
