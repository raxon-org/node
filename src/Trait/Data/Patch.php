<?php

namespace Raxon\Node\Trait\Data;

use Raxon\Module\Cli;
use Raxon\Module\Controller;
use Raxon\Module\Core;
use Raxon\Module\Data as Storage;

use Raxon\Module\Event;
use Raxon\Node\Service\Security;

use Exception;

trait Patch {

    /**
     * @throws Exception
     */
    public function patch($class, $role, $node=[], $options=[]): false | array
    {
        $options = Core::object($options, Core::OBJECT_ARRAY);
        if(!array_key_exists('function', $options)){
            $options['function'] = __FUNCTION__;
        }
        $nodeList = [$node];
        $response = $this->patch_many($class, $role, $nodeList, $options);
        return $this->single($response);
    }

    /**
     * @throws Exception
     */
    public function patch_many($class, $role, $nodeList=[], $options=[]): false | array
    {
        $name = Controller::name($class);
        $object = $this->object();
        $options = Core::object($options, Core::OBJECT_ARRAY);
        $start = false;
        if(
            array_key_exists('duration', $options) &&
            $options['duration'] === true
        ){
            $start = microtime(true);
        }
        if(!array_key_exists('function', $options)){
            $options['function'] = __FUNCTION__;
        }
        if(!array_key_exists('import', $options)){
            $options['import'] = false;
        }
        if(!array_key_exists('relation', $options)){
            $options['relation'] = false;
        }
        if(!array_key_exists('transaction', $options)){
            $options['transaction'] = false;
        }
        if(!array_key_exists('memory', $options)){
            $options['memory'] = false;
        }
        $relation = $options['relation'];
        $options['relation'] = false; //first patching without relation
        if(!Security::is_granted(
            $class,
            $role,
            $options
        )){
            return false;
        }
        $transaction = $object->config('node.transaction.' . $name);
        if(
            $options['import'] === false &&
            empty($transaction)
        ){
            $this->lock($class, $options);
        }
        $dir_data = $object->config('project.dir.node') .
            'Data' .
            $object->config('ds')
        ;
        $url = $dir_data .
            $name .
            $object->config('extension.json')
        ;
        $dir_validate = $object->config('project.dir.node') .
            'Validate'.
            $object->config('ds')
        ;
        $validate_url =
            $dir_validate .
            $name .
            $object->config('extension.json');

        $start = microtime(true);
        if($transaction === true){
            $data = $object->data_read($url, sha1($url));
        } else {
            $data = $object->data_read($url);
        }
        if($data){
            $list = $data->get($name);
            if(!is_array($list)){
                throw new Exception('Array expected...');
            }
        } else {
            throw new Exception('Data expected...');
        }
        $uuid = [];
        foreach($list as $nr => $record){
            $uuid[$record->uuid] = $nr;
        }
        $error = [];
        $result = [];
        $object_data = null;
        $count = 0;
        foreach($nodeList as $nr => $node){
            if(
                is_object($node) &&
                get_class($node) === Storage::class
            ){
                $node = $node->data();
            } else {
                $node = (object) $node;
                //nothing, was below...
                //$node = Core::object($node, Core::OBJECT_OBJECT);
            }
            $record = (object) [];
            if(property_exists($node, 'uuid')){
                if(array_key_exists($node->uuid, $uuid)){
                    $list_nr = $uuid[$node->uuid];
                    $record = $list[$list_nr];
                }
            }
            $object->request('node', Core::object_merge($record, $node));
            $object->request('node.#class', $name);
            if(
                array_key_exists('validation', $options) &&
                $options['validation'] === false
            ){
                $validate = (object) ['success' => true];
            } else {
                $validate = $this->validate($object, $object->request('node'), $validate_url,  $name . '.patch', $options['function']);
            }
            if($validate) {
                if ($validate->success === true) {
                    $expose = $this->expose_get(
                        $object,
                        $name,
                        $name . '.' . $options['function'] . '.output'
                    );
                    $node = new Storage();
                    $node->data($object->request('node'));
                    $node->set('#class', $name);
                    if (
                        $expose &&
                        $role
                    ) {
                        $node = $this->expose(
                            $node,
                            $expose,
                            $name,
                            $options['function'],
                            $role
                        );
                        $record = $node->data();
                        if(Core::object_is_empty($record)){
                            throw new Exception('Empty node after expose...');
                        }
                        if(property_exists($record, 'uuid')){
                            if(array_key_exists($record->uuid, $uuid)){
                                $list_nr = $uuid[$record->uuid];
                                if($relation === true){
                                    $list[$list_nr] = clone $record; //don't need relation
                                    $options['relation'] = true;
                                    if(!$object_data){
                                        $object_url = $object->config('project.dir.node') .
                                            'Object' .
                                            $object->config('ds') .
                                            $name .
                                            $object->config('extension.json')
                                        ;
                                        if (
                                            $options['transaction'] === true ||
                                            $options['memory'] === true
                                        ) {
                                            $object_data = $object->data_read($object_url, sha1($object_url));
                                        } else {
                                            $object_data = $object->data_read($object_url);
                                        }
                                    }
                                    //need to update node here, so it gets a relation.
                                    $record = $this->relation($record, $object_data, $role, $options);
                                    //collect relation mtime
                                } else {
                                    $list[$list_nr] = $record;
                                }
                                if(
                                    array_key_exists('event', $options) &&
                                    $options['event'] === true
                                ){
                                    Event::trigger($object, 'raxon.org.node.patch', [
                                        'class' => $name,
                                        'node' => $record,
                                        'options' => $options,
                                        'role' => $role
                                    ]);
                                }
                                if(
                                    array_key_exists('function', $options) &&
                                    $options['function'] === __FUNCTION__
                                ){
                                    $result[] = $record->uuid;
                                } else {
                                    $result[] = $record;
                                }
                            }
                        }
                        if($options['import'] === true){
                            $number = $object->config('raxon.org.node.import.list.number');
                            if(empty($number)){
                                $number = 1;
                            } else {
                                $number++;
                            }
                            $object->config('raxon.org.node.import.list.number', $number);
                            $amount = $object->config('raxon.org.node.import.list.count');
                            if($amount > 0){
                                if($number === 1){
                                    echo 'Imported (PATCH) ' . $number . ' of ' . $amount . ' nodes ('. round(($number / $amount) * 100 , 2) .' %)...' . PHP_EOL;
                                }
                                elseif($number % 10 === 0){
                                    $clock = $object->config('raxon.org.node.import.time.clock');
                                    if(!$clock){
                                        $clock = $object->config('raxon.org.node.import.time.clock', microtime(true));
                                    }
                                    $now = microtime(true);
                                    if($now - $clock > 1){
                                        $object->config('raxon.org.node.import.time.clock', $now);
                                        $duration = $now - $object->config('time.start');
                                        $time_left = $duration / $number * ($amount - $number);
                                        $time_left = Core::time_format($time_left);
                                        if($number > 1){
                                            echo Cli::tput('cursor.up');
                                            echo str_repeat(' ', Cli::tput('columns')) . PHP_EOL;
                                            echo Cli::tput('cursor.up');
                                        }
                                        echo 'Imported (PATCH) ' . $number . ' of ' . $amount . ' nodes ('. round(($number / $amount) * 100 , 2) .' %), ' . $time_left . '.' . PHP_EOL;
                                    }
                                }
                                elseif($number === $amount){
                                    echo Cli::tput('cursor.up');
                                    echo str_repeat(' ', Cli::tput('columns')) . PHP_EOL;
                                    echo Cli::tput('cursor.up');
                                    echo 'Imported (PATCH) ' . $number . ' of ' . $amount . ' nodes ('. round(($number / $amount) * 100 , 2) .' %)...' . PHP_EOL;
                                }
                            }
                        }
                        $count++;
                    }
                } else {
                    $error[] = $validate->test;
                }
            }
        }
        $object->config('delete', 'raxon.org.node.import.list');
        if(!empty($error)){
            $response = [];
            $response['error'] = $error;
            if(
                $options['import'] === false &&
                empty($transaction)
            ){
                $this->unlock($class);
            }
            return $response;
        }
        $data->set($name, $list);
        $response = [];
        $response['list'] = $result;
        $response['count'] = $count;
        if($transaction === true){
            $object->data(sha1($url), $data);
            $response['transaction'] = true;
        } else {
            $write = $data->write($url);
            $response['byte'] = $write;
            $response['transaction'] = false;
            if($options['import'] === false){
                $this->unlock($class);
            }
        }
        if($start){
            $response['duration'] = (object) [
                'boot' => ($start - $object->config('time.start')) * 1000,
                'total' => (microtime(true) - $object->config('time.start')) * 1000,
                'nodelist' => (microtime(true) - $start) * 1000
            ];
            $response['duration']->item_per_second = ($response['count'] / $response['duration']->total) * 1000;
            $response['duration']->item_per_second_nodelist = ($response['count'] / $response['duration']->nodelist) * 1000;
        }
        return $response;
    }
}