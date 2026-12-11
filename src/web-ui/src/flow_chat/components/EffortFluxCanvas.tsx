import { useEffect, useRef } from 'react';

export type EffortHeatStep = 0 | 1 | 2 | 3 | 4 | 5;

export interface FluxPalette {
  heat: number;
  start: readonly [number, number, number, number];
  end: readonly [number, number, number, number];
  startCss: string;
  endCss: string;
}

/**
 * Exact Tern `pk-level` heat ramp (MIT, Stencil Labs):
 * 0: neutral slate (still)
 * 1: sky
 * 2: royal blue
 * 3: indigo -> violet
 * 4: purple -> magenta
 * 5: fire -> amber
 */
export const EFFORT_FLUX_PALETTES: Record<EffortHeatStep, FluxPalette> = {
  0: {
    heat: 0.0,
    start: [128 / 255, 128 / 255, 140 / 255, 0.45],
    end: [128 / 255, 128 / 255, 140 / 255, 0.60],
    startCss: 'rgb(128 128 140 / 45%)',
    endCss: 'rgb(128 128 140 / 60%)',
  },
  1: {
    heat: 0.2,
    start: [0x0a / 255, 0x6f / 255, 0xae / 255, 1],
    end: [0x16 / 255, 0x8b / 255, 0xd0 / 255, 1],
    startCss: '#0a6fae',
    endCss: '#168bd0',
  },
  2: {
    heat: 0.4,
    start: [0x2f / 255, 0x5f / 255, 0xe6 / 255, 1],
    end: [0x4a / 255, 0x8c / 255, 0xff / 255, 1],
    startCss: '#2f5fe6',
    endCss: '#4a8cff',
  },
  3: {
    heat: 0.6,
    start: [0x55 / 255, 0x46 / 255, 0xe8 / 255, 1],
    end: [0x92 / 255, 0x68 / 255, 0xf7 / 255, 1],
    startCss: '#5546e8',
    endCss: '#9268f7',
  },
  4: {
    heat: 0.8,
    start: [0x8d / 255, 0x34 / 255, 0xd4 / 255, 1],
    end: [0xe8 / 255, 0x41 / 255, 0x8f / 255, 1],
    startCss: '#8d34d4',
    endCss: '#e8418f',
  },
  5: {
    heat: 1.0,
    start: [0xf0 / 255, 0x44 / 255, 0x1a / 255, 1],
    end: [0xff / 255, 0xc2 / 255, 0x4a / 255, 1],
    startCss: '#f0441a',
    endCss: '#ffc24a',
  },
};

const VERTEX_SHADER = `
attribute vec2 a_pos;
void main() {
  gl_Position = vec4(a_pos, 0.0, 1.0);
}
`;

// Direct GLSL ES 1.00 port of Tern's flux.rs energy stream shader.
const FRAGMENT_SHADER = `
precision mediump float;

uniform vec2 u_size;
uniform float u_dpr;
uniform float u_heat;
uniform float u_time;
uniform vec4 u_start;
uniform vec4 u_end;

const float FLUX_LOOP = 60.0;
const float FLUX_CELLS = 16.0;
const float FLUX_TAU = 6.2831853;

float flux_wrap_x(float x) {
  return x - FLUX_CELLS * floor(x / FLUX_CELLS);
}

float flux_hash(vec2 c) {
  return fract(sin(dot(c, vec2(127.1, 311.7))) * 43758.5453);
}

float flux_noise(vec2 p) {
  vec2 i = floor(p);
  vec2 f = fract(p);
  vec2 u = f * f * (3.0 - 2.0 * f);
  float x0 = flux_wrap_x(i.x);
  float x1 = flux_wrap_x(i.x + 1.0);
  float y1 = i.y + 1.0;
  float a = flux_hash(vec2(x0, i.y));
  float b = flux_hash(vec2(x1, i.y));
  float c = flux_hash(vec2(x0, y1));
  float d = flux_hash(vec2(x1, y1));
  return mix(mix(a, b, u.x), mix(c, d, u.x), u.y);
}

float flux_pulse(float t, float cycles) {
  return 0.5 + 0.5 * sin(t * FLUX_TAU * cycles / FLUX_LOOP);
}

void main() {
  vec2 size = max(u_size, vec2(1.0));
  // Convert framebuffer pixels back to CSS pixels so noise, sparks, and front width match Tern at any DPI.
  vec2 fragCss = gl_FragCoord.xy / max(u_dpr, 1.0);
  vec2 local = vec2(fragCss.x, size.y - fragCss.y);
  vec2 uv = clamp(local / size, vec2(0.0), vec2(1.0));
  float heat = clamp(u_heat, 0.0, 1.0);
  float t = u_time;

  vec3 rgb = mix(u_start.rgb, u_end.rgb, smoothstep(0.0, 1.0, uv.x));
  float alpha = mix(u_start.a, u_end.a, uv.x);

  if (heat > 0.0) {
    float wraps = 1.0 + floor(heat * heat * 14.0);
    float drift = wraps * FLUX_CELLS / FLUX_LOOP * t;
    vec2 q = vec2(local.x / 38.0 - drift, local.y / 9.0);
    float n1 = flux_noise(q);
    float n2 = flux_noise(vec2(2.0 * q.x - drift, 2.0 * q.y + 3.1));
    float n = n1 * 0.65 + n2 * 0.35;

    // Energy: the gradient brightens and dims with the stream.
    float amp = 0.05 + 0.2 * heat;
    rgb = rgb * (1.0 + amp * (n - 0.5) * 2.0);

    // Filaments along the stream's ridges, from middle heat up.
    if (heat > 0.25) {
      float ridge = 1.0 - abs(n * 2.0 - 1.0);
      float wisp = pow(max(ridge, 0.0001), mix(30.0, 10.0, heat)) * smoothstep(0.25, 0.7, heat);
      rgb = mix(rgb, vec3(1.0), wisp * 0.4);
    }

    // Fire near the top: rising flames and sparks riding the stream.
    float fire = smoothstep(0.82, 1.0, heat);
    if (fire > 0.0) {
      vec3 flame = mix(u_start.rgb, u_end.rgb, smoothstep(0.2, 0.9, n + (1.0 - uv.y) * 0.35));
      rgb = mix(rgb, flame, fire * 0.75);
      vec2 s = vec2(local.x / 7.0 - 6.0 * drift, local.y / 7.0);
      vec2 center = fract(s) - 0.5;
      if (dot(center, center) < 0.068) {
        vec2 id = floor(s) + vec2(41.0, 17.0);
        float h = flux_hash(vec2(flux_wrap_x(id.x), id.y));
        if (h >= 0.85) {
          float twinkle = 0.5 + 0.5 * sin(t * FLUX_TAU * 150.0 / FLUX_LOOP + h * FLUX_TAU);
          float spark = smoothstep(0.26, 0.0, length(center)) * twinkle;
          rgb = rgb + vec3(1.0, 0.86, 0.6) * spark * fire;
        }
      }
    }

    // Luminous front edge where the fill stops, pulsing with heat.
    float front = smoothstep(size.x - 22.0, size.x, local.x);
    if (front > 0.0) {
      float pulse = 0.7 + 0.3 * flux_pulse(t, 30.0 + 60.0 * floor(heat * 3.0));
      rgb = mix(rgb, vec3(1.0), front * (0.12 + 0.3 * heat) * pulse);
    }
  }

  vec4 c = clamp(vec4(rgb, alpha), vec4(0.0), vec4(1.0));
  gl_FragColor = vec4(c.rgb * c.a, c.a);
}
`;

function compileShader(gl: WebGLRenderingContext, type: number, source: string): WebGLShader | null {
  const shader = gl.createShader(type);
  if (!shader) return null;
  gl.shaderSource(shader, source);
  gl.compileShader(shader);
  if (!gl.getShaderParameter(shader, gl.COMPILE_STATUS)) {
    gl.deleteShader(shader);
    return null;
  }
  return shader;
}

interface EffortFluxCanvasProps {
  heatStep: EffortHeatStep;
  active: boolean;
}

/**
 * GPU WebGL canvas rendering Tern's `flux()` shader exclusively while the
 * reasoning popover is open and visible. Stops rAF immediately when closed or
 * hidden, falling back cleanly to the static CSS gradient underneath.
 */
export function EffortFluxCanvas({ heatStep, active }: EffortFluxCanvasProps) {
  const canvasRef = useRef<HTMLCanvasElement>(null);
  const paletteRef = useRef<FluxPalette>(EFFORT_FLUX_PALETTES[heatStep]);
  const wakeRef = useRef<(() => void) | null>(null);
  paletteRef.current = EFFORT_FLUX_PALETTES[heatStep];

  useEffect(() => {
    wakeRef.current?.();
  }, [heatStep]);

  useEffect(() => {
    const canvas = canvasRef.current;
    if (!active || !canvas) return;
    if (typeof WebGLRenderingContext === 'undefined') return;
    if (typeof window !== 'undefined' && window.matchMedia?.('(prefers-reduced-motion: reduce)').matches) {
      return;
    }

    let gl: WebGLRenderingContext | null = null;
    try {
      gl = canvas.getContext('webgl', {
        alpha: true,
        antialias: false,
        depth: false,
        stencil: false,
        premultipliedAlpha: true,
        preserveDrawingBuffer: false,
        powerPreference: 'low-power',
      });
    } catch {
      gl = null;
    }
    if (!gl) return;

    const vs = compileShader(gl, gl.VERTEX_SHADER, VERTEX_SHADER);
    const fs = compileShader(gl, gl.FRAGMENT_SHADER, FRAGMENT_SHADER);
    if (!vs || !fs) {
      if (vs) gl.deleteShader(vs);
      if (fs) gl.deleteShader(fs);
      return;
    }

    const program = gl.createProgram();
    if (!program) {
      gl.deleteShader(vs);
      gl.deleteShader(fs);
      return;
    }
    gl.attachShader(program, vs);
    gl.attachShader(program, fs);
    gl.linkProgram(program);
    gl.deleteShader(vs);
    gl.deleteShader(fs);
    if (!gl.getProgramParameter(program, gl.LINK_STATUS)) {
      gl.deleteProgram(program);
      return;
    }

    const buffer = gl.createBuffer();
    gl.bindBuffer(gl.ARRAY_BUFFER, buffer);
    gl.bufferData(gl.ARRAY_BUFFER, new Float32Array([-1, -1, 1, -1, -1, 1, 1, 1]), gl.STATIC_DRAW);

    const posLoc = gl.getAttribLocation(program, 'a_pos');
    const sizeLoc = gl.getUniformLocation(program, 'u_size');
    const dprLoc = gl.getUniformLocation(program, 'u_dpr');
    const heatLoc = gl.getUniformLocation(program, 'u_heat');
    const timeLoc = gl.getUniformLocation(program, 'u_time');
    const startLoc = gl.getUniformLocation(program, 'u_start');
    const endLoc = gl.getUniformLocation(program, 'u_end');

    gl.useProgram(program);
    gl.enableVertexAttribArray(posLoc);
    gl.vertexAttribPointer(posLoc, 2, gl.FLOAT, false, 0, 0);

    let cssW = 0;
    let cssH = 0;
    let currentDpr = 1;
    const syncSize = () => {
      const rect = canvas.getBoundingClientRect();
      currentDpr = Math.min(window.devicePixelRatio || 1, 2);
      cssW = Math.max(1, rect.width);
      cssH = Math.max(1, rect.height);
      const pw = Math.max(1, Math.round(cssW * currentDpr));
      const ph = Math.max(1, Math.round(cssH * currentDpr));
      if (canvas.width !== pw || canvas.height !== ph) {
        canvas.width = pw;
        canvas.height = ph;
      }
      gl!.viewport(0, 0, pw, ph);
    };
    syncSize();

    let rafId = 0;
    let disposed = false;
    const startedAt = performance.now();

    const draw = (now: number) => {
      rafId = 0;
      if (disposed || document.hidden) return;
      const palette = paletteRef.current;
      const rect = canvas.getBoundingClientRect();
      if (Math.abs(rect.width - cssW) > 0.5 || Math.abs(rect.height - cssH) > 0.5) {
        syncSize();
      }
      const elapsedSec = ((now - startedAt) / 1000) % 60;

      gl!.uniform2f(sizeLoc, cssW, cssH);
      gl!.uniform1f(dprLoc, currentDpr);
      gl!.uniform1f(heatLoc, palette.heat);
      gl!.uniform1f(timeLoc, elapsedSec);
      gl!.uniform4f(startLoc, palette.start[0], palette.start[1], palette.start[2], palette.start[3]);
      gl!.uniform4f(endLoc, palette.end[0], palette.end[1], palette.end[2], palette.end[3]);
      gl!.drawArrays(gl!.TRIANGLE_STRIP, 0, 4);

      if (palette.heat > 0) {
        rafId = requestAnimationFrame(draw);
      }
    };

    const schedule = () => {
      if (!disposed && !document.hidden && !rafId) {
        rafId = requestAnimationFrame(draw);
      }
    };
    wakeRef.current = schedule;

    const observer = typeof ResizeObserver !== 'undefined'
      ? new ResizeObserver(() => {
          syncSize();
          schedule();
        })
      : null;
    observer?.observe(canvas);

    const onVisibility = () => {
      if (document.hidden) {
        if (rafId) {
          cancelAnimationFrame(rafId);
          rafId = 0;
        }
      } else {
        schedule();
      }
    };
    document.addEventListener('visibilitychange', onVisibility);
    schedule();

    return () => {
      disposed = true;
      wakeRef.current = null;
      if (rafId) cancelAnimationFrame(rafId);
      document.removeEventListener('visibilitychange', onVisibility);
      observer?.disconnect();
      if (buffer) gl!.deleteBuffer(buffer);
      gl!.deleteProgram(program);
    };
  }, [active]);

  if (!active) return null;

  return <canvas ref={canvasRef} className="openbitfun-effort-slider__flux" aria-hidden="true" />;
}
