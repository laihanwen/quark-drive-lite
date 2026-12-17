# Quark Drive Lite Design System

适用范围：Tauri 2 桌面界面、`quark-web` 无桌面界面和本地预览容器。

## Direction

本项目的视觉方向固定为：

- **Swiss Minimal**：清晰网格、中性表面、1px 边界、稳定层级，不依赖营销页装饰。
- **Fluent 2-inspired interaction**：桌面级焦点、选择、菜单、弹层和克制动效。
- **Accessible & Ethical baseline**：键盘可达、语义清晰、非颜色单一编码。
- **Data-dense operational UI**：文件浏览与传输中心优先保证扫描速度，不把内容包装成大型营销卡片。

应用壳采用 `Sidebar + Topbar + Workspace`：

1. Sidebar：主导航、当前账号、剩余空间和退出。
2. Topbar：目录导航、搜索、页面上下文和主要操作。
3. Workspace：文件表格、传输队列、功能管理或设置内容。
4. Inspector：按需显示的文件详情侧栏。

## Non-negotiable Constraints

- 纯本地 CSS、SVG 和系统字体；不加载 Google Fonts、第三方图标或运行时脚本。
- 不使用 GSAP。只使用短时 CSS 状态过渡与必要的加载动画。
- 深色主题使用深石墨/午夜蓝表面，不使用纯黑加霓虹色。
- 图标只承担紧凑语义，不单独依赖颜色表达状态。
- 保留所有现有功能、IPC 方法、快捷键和深浅主题行为。
- 主题默认跟随系统外观；允许固定浅色或深色，并在系统外观变化时即时同步。
- Windows 使用系统标题栏，不额外安装原生“文件”菜单栏。
- `prefers-reduced-motion` 下禁用非必要动画。
- 桌面最小窗口为 `760×520`，窄窗口不得出现页面级横向滚动。

## Color Tokens

### Light

| Role | Value | Existing token |
|---|---|---|
| App background | `#EDF1F6` | `--bg` |
| Primary surface | `#FFFFFF` | `--panel` |
| Secondary surface | `#F6F8FB` | `--panel-2` |
| Muted surface | `#EEF2F7` | `--panel-3` |
| Primary text | `#0F172A` | `--text` |
| Secondary text | `#465368` | `--text-2` |
| Tertiary text | `#607086` | `--text-3` |
| Border | `#DCE4EE` | `--border` |
| Strong border | `#B9C5D5` | `--border-strong` |
| Primary blue | `#2563EB` | `--primary` |
| Folder/file accent | `#D97706` | `--accent` |
| Success | `#0B7A57` | `--ok` |
| Warning | `#A35F00` | `--warn` |
| Danger | `#CC2232` | `--danger` |

### Dark

| Role | Value |
|---|---|
| App background | `#0F131A` |
| Primary surface | `#161B24` |
| Secondary surface | `#1B212C` |
| Muted surface | `#222A37` |
| Primary text | `#EDF2F8` |
| Secondary text | `#B9C3D2` |
| Tertiary text | `#8E9AAD` |
| Border | `#283140` |
| Strong border | `#3A4658` |
| Primary blue | `#6B96FF` |
| Folder/file accent | `#F0B44C` |

## Spacing And Density

- 4px base rhythm: `4, 8, 12, 16, 20, 24, 32`.
- Sidebar width: `232px`; compact breakpoint: `184px`; phone-width web preview fallback: `60px` icon rail below `740px`.
- Topbar minimum height: `58px`.
- File row height: `44px`, header height: `38px`.
- Settings row padding: `14px 18px`.
- Dialog radius: `14px`; cards: `12px`; controls: `8px`.
- Only floating layers use larger shadows. Tables and settings use borders, not elevation.

## Typography

- Font: `system-ui, -apple-system, "Segoe UI", "PingFang SC", "Microsoft YaHei", sans-serif`.
- Mono: `ui-monospace, "SF Mono", Consolas, monospace`.
- Base UI: `13–14px`, line-height `1.45–1.55`.
- Page titles: `20px / 700`; section titles: `15px / 650`.
- Body text must not fall below `12px`.
- Long paths, filenames, durations and speeds use ellipsis or wrap without changing row height.

## Component Rules

### Navigation

- Active item uses primary-soft fill and a short 2px indicator.
- No icon-only unlabeled navigation.
- Badges use text/numbers and tabular numerals.
- Deep directory paths collapse ancestors into one `···` menu and reserve the remaining width for the current folder name.
- At laptop widths, secondary account metadata collapses before the directory path.
- Account avatar remains interactive at compact widths and opens nickname, membership, quota and account-setting actions.
- Non-blocking updates, announcements and coupons live in one topbar notification center; only authentication, bridge and active-operation failures remain inline.

### File Workspace

- Toolbar is one compact surface above the table.
- The table is a single panel, not floating cards per row.
- Bulk actions dock between the table and status bar and reserve their own height instead of covering rows.
- Selected row uses subtle blue fill + 2px start indicator.
- Row actions appear on hover/focus; always visible on touch/no-hover devices.
- File-type icons use compact tinted containers. Folder/file accent is amber, document blue, image green, video rose, audio violet.
- Inspector is secondary; opening it must not hide essential toolbar actions.

### Transfer Center

- Header includes compact status metrics: active, paused, completed and failed.
- Show Motrix availability, endpoint/version metadata and a direct recovery action; unavailable status is repeated in the transfer view before users attempt a download.
- Queue is a single bordered list with rows separated by 1px borders.
- Status uses icon + text + semantic color, never color alone.
- Progress changes width only; hover and buttons never shift layout.

### Settings And Features

- Settings use a persistent category rail plus one independently scrolling content panel; settings are never stacked into one long page with sticky overlays.
- The category rail includes a local settings search, one active section, keyboard arrow navigation, and a separate feature-management entry.
- Settings search filters matching rows inside a category and reports the result count; clearing search restores every row.
- Each settings panel has one clear heading, a short purpose statement, and stacked cards with restrained row dividers.
- Below 1020px the category rail becomes a horizontal tab strip, keeps the active tab in view, and hides its scrollbar.
- Feature groups form a two-column grid on wide screens and one column below 980px.
- Switches and segmented controls use clear focus and pressed states.
- Hints stay under their labels and cap around 64 characters per line where space permits.

### Dialogs And Menus

- Scrim uses enough contrast to isolate the dialog.
- Header, body, footer have stable spacing and visible focus.
- Escape routes remain available; primary actions stay at the right on desktop.

### Motion

- Fast state: `120ms`.
- Standard transition: `180ms`.
- Slow overlay/panel: `240ms`.
- Hover never uses layout-shifting scale transforms.
- Loading uses restrained opacity or progress transitions.
- Reduced motion disables non-essential transformations and loops.

## Page Patterns

### Files

`Sidebar > Topbar crumb/search > Compact toolbar > File table > Status bar > Optional inspector`

### Transfers

`Page heading/actions > Status metric strip > Filter/search toolbar > Unified queue > Pagination`

### Settings

`Category rail/search > Single section panel > Section intro > Focused setting cards`

### Feature Management

`Preset cards > Search/filter toolbar > Two-column feature groups`

## Anti-Patterns

- 不使用玻璃拟态、拟物、Neumorphism、Claymorphism 或 3D。
- 不使用营销 Hero、渐变价格卡或大型装饰插画。
- 不使用滚动触发动画、自定义光标或运动后布局偏移。
- 不以纯黑背景配高饱和霓虹表达专业感。
- 不引入外部字体或图标 CDN。

## Pre-Delivery Checklist

- [ ] Light and dark modes both have readable surfaces and borders.
- [ ] Normal text contrast is at least 4.5:1.
- [ ] Keyboard focus is visible and never obscured by sticky UI.
- [ ] Icon-only controls have an accessible name.
- [ ] Decorative icons beside labels are hidden from assistive technology.
- [ ] Controls have hover, pressed, focus and disabled states.
- [ ] Reduced motion disables non-essential animation.
- [ ] No page-level horizontal overflow at 760px.
- [ ] Files and transfers remain usable at 1200×780 and 760×520.
- [ ] No external network assets are introduced.
