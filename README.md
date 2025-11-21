# Real-Time Communication Demo

A React application that visualizes and compares different real-time communication methods: WebSocket, HTTP Polling, Long Polling, and Server-Sent Events (SSE).

## Features

- Interactive simulation of real-time communication methods
- Visual network activity animation
- Connection details showing HTTP headers and protocols
- Packet/frame breakdown with TCP + application-layer context
- Packet capture snapshot with OSI-layer analysis
- Interactive packet list with selectable layer stack visualizer
- Real-time connection logs
- Bandwidth comparison across different methods

## Getting Started

### Prerequisites

- Node.js (v18 or higher)
- npm or yarn

### Installation

1. Install dependencies:

```bash
npm install
```

2. Start the development server:

```bash
npm run dev
```

3. Open your browser and navigate to the URL shown in the terminal (usually `http://localhost:5173`)

### Build for Production

```bash
npm run build
```

The built files will be in the `dist` directory.

### Preview Production Build

```bash
npm run preview
```

## Technologies Used

- **React 18** - UI library
- **TypeScript** - Type safety
- **Vite** - Build tool and dev server
- **Tailwind CSS** - Styling
- **Lucide React** - Icons

## Project Structure

```
demo/
├── src/
│   ├── components/
│   │   └── RealtimeDemo.tsx    # Main component
│   ├── App.tsx                  # App entry point
│   ├── main.tsx                 # React DOM render
│   └── index.css                # Global styles with Tailwind
├── index.html                   # HTML template
├── package.json                 # Dependencies and scripts
├── tsconfig.json                # TypeScript configuration
├── vite.config.ts               # Vite configuration
├── tailwind.config.js           # Tailwind CSS configuration
└── postcss.config.js            # PostCSS configuration
```

## Available Scripts

- `npm run dev` - Start development server
- `npm run build` - Build for production
- `npm run preview` - Preview production build
- `npm run lint` - Run ESLint

## License

MIT
