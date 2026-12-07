import { useRoutes } from 'react-router-dom';
import { appRoutes } from './app/routes';

export function App(): JSX.Element {
  return useRoutes(appRoutes) as JSX.Element;
}

export default App;
